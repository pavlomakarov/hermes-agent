# План переходу на Graph-підхід до співпраці агентів (Hermes Kanban DAG)

## Мета
Перевести багатоагентну роботу на **детермінований DAG-плагін** (`/opt/data/plugins/kanban-graph/`) поверх уже наявного `hermes_cli/kanban_db.py` + `dispatch_in_gateway`, **без змін у ядрі `/opt/hermes`**:
- LLM-оркестратор формує **один декларативний DAG** (вузли, залежності, власники, контракти входу/виходу/перевірок).
- Детермінований код створює граф, валідує відсутність циклів, відстежує `parents` через `recompute_ready(conn)` і підкладає `artifacts` батька дитині.
- Координатор **прокидається після кожного вузла** (стандартний `notify_in_gateway`), бачить компактний зріз `kanban_graph_status` і валідує перехід до наступного кроку перед/під час його запуску.

---

## Що вже є в кодовій базі (`/home/pavlo/workspaces/hermes-source`)
- `hermes_cli/kanban_db.py`:
  - `create_task()`, `link_tasks()` — ребра `parents` (`task_links`).
  - `complete_task()` — перевіряє `_parents_satisfied(conn, task_id)`, зберігає `metadata` / `artifacts`, викликає `recompute_ready(conn)` (переводить дочірні `todo` → `ready`) і `_fire_task_hook("kanban_task_completed", ...)`.
  - `build_worker_context()` + `hermes_cli/kanban_db_context.py` (`_ctx_parent_results`) — передає результати `done`-батьків у контекст дочірнього воркера.
- `gateway`: `dispatch_in_gateway` + `notify_in_gateway` уже вміють підхоплювати `ready`-картки й будити батьківський тред.

## Що заважає зараз
1. **Немає атомарного створення/оновлення DAG:** LLM викликає 5–15 окремих `kanban_create` + `kanban_link`, помиляється в ребрах, дублює картки або губить граф при compaction/OOB.
2. **Немає одного компактного вигляду графа:** агент робить десятки `kanban_list` / `kanban_show` (+86 KB), щоб зрозуміти, що запущено і де блокер.
3. **Нечіткий контракт вузла:** передається вільний текст замість структурованих `inputs / checks / outputs (artifacts)`.
4. **Перевантажений `task-graph-execution/SKILL.md` (16.5 KB):** змішує цикл графа з Linear-аудитом, WSL-чекаутами й іншими процедурами.

---

## Фаза 1. Схема декларативного DAG та атомарне застосування (`kanban_graph.py`)

### 1.1. Новий модуль `hermes_cli/kanban_graph.py`
Реалізувати 2 основні функції:

1. **`apply_graph(conn, spec: dict, *, creator: str, board: str | None = None, dry_run: bool = False) -> dict`**
   - **Формат входу (`spec`):**
     ```json
     {
       "graph_id": "pav160-memory-fix",
       "title": "Memory & Knowledge Fixes",
       "nodes": [
         {
           "key": "diagnose",
           "title": "Diagnose mem0 & quarantine",
           "assignee": "operator",
           "deps": [],
           "inputs": ["repo=/opt/data/scripts/hermes-knowledge"],
           "checks": ["pytest test_gateway_export.py"],
           "outputs": ["diag_report.md"],
           "priority": "high"
         },
         {
           "key": "apply_fix",
           "title": "Apply quarantine fix",
           "assignee": "coding",
           "deps": ["diagnose"],
           "inputs": ["from:diagnose:diag_report.md"],
           "checks": ["pytest test_gateway_export.py"],
           "outputs": ["patch_applied.diff"]
         }
       ]
     }
     ```
   - **Валідація перед записом (fail-fast):**
     - Перевірка унікальності `node.key`, існування всіх `deps` у `nodes`, відсутність циклів (топологічне сортування / Kahn's algorithm).
     - Перевірка валідності `assignee` проти списку відомих профілів.
     - Перевірка, що у кожного вузла заповнені `title`, `assignee`, `checks` (щоб воркер мав критерій `done`).
   - **Ідемпотентне створення в одній транзакції:**
     - Кожному вузлу формується `idempotency_key = f"graph:{graph_id}:{node.key}"`.
     - Якщо картка з таким `idempotency_key` вже існує — **не створювати дубль**, а використати її `task_id` (і оновити `deps`, якщо граф розширили).
     - Створити ребра `link_tasks(conn, parent_id, child_id)` у топологічному порядку; викликати `recompute_ready(conn)` один раз наприкінці.
   - **Повернення:** компактна мапа `{key -> task_id, status}` + список root/ready вузлів (без зайвого тексту).

2. **`render_graph(conn, root_or_graph_id: str) -> dict`**
   - Знаходить усі вузли графа (за `graph_id` у `idempotency_key` або обходом `task_links` від `root_id`).
   - Повертає компактний JSON + короткий ASCII-статус:
     - `counts` (`done`, `running`, `ready`, `todo`, `blocked`, `review`),
     - для кожного вузла лише: `key`, `task_id`, `status`, `assignee`, `deps`, `last_run_id`, `block_reason` (без тіл коментарів і без повних логів!).

---

## Фаза 2. Плагін `kanban-graph` (`/opt/data/plugins/kanban-graph/`)

Замість змін у ядрі `/opt/hermes`, реєструвати все через `PluginContext`:
1. **MCP-інструменти (`ctx.register_tool`):**
   - `kanban_graph_apply(spec: dict, dry_run: bool = False)` — викликає `kanban_graph.apply_graph(...)`.
   - `kanban_graph_status(graph_id_or_task_id: str)` — викликає `kanban_graph.render_graph(...)` (заміняє 10–15 викликів `kanban_list`/`kanban_show`).
2. **CLI (`ctx.register_cli_command`):**
   - `hermes graph apply <file.json> [--dry-run]`
   - `hermes graph show <graph_id_or_task_id> [--json]`

---

## Фаза 3. Контракт вузла і чистий контекст воркера (`hermes_cli/kanban_db_context.py`)

1. **Передача `inputs` / `checks` / `outputs` у тілі картки:**
   - `apply_graph` форматує `body` кожної картки за єдиним коротким шаблоном:
     `## Inputs`, `## Checks (required for done)`, `## Expected Outputs`.
2. **Доопрацювати `_ctx_parent_results()` у `hermes_cli/kanban_db_context.py`:**
   - Для кожного `done`-батька передавати дочірньому вузлу:
     - `parent_task_id` + `status`,
     - список зафіксованих `artifacts` (шляхи/хєші з `task_attachments` / `metadata.artifacts`),
     - короткий `summary` (обмежений, без повних логів).
   - У `build_worker_context()` для графових карток не роздувати контекст довгою сторонньою історією (`_ctx_role_history`), якщо вузол самодостатній.

---

## Фаза 4. Wake-валідація переходів (без змін у `gateway`)

1. **Стандартний `notify_in_gateway` залишається без змін:** після завершення вузла `A` координатор прокидається.
2. **Швидка валідація наступного кроку через `kanban_graph_status` + `kanban_task_completed` hook:**
   - Хук плагіна `kanban_task_completed` гарантує, що `artifacts` і `summary` вузла `A` уже прикріплені до дочірнього вузла `B`.
   - Координатор одним викликом `kanban_graph_status` перевіряє, що `A` реально виконав `checks`, підтверджує перехід на `B` (або коригує/блокує `B`, якщо `A` згенерував сміття).

---

## Фаза 5. Спрощення `task-graph-execution/SKILL.md` та візуалізація

1. **Розділити `/opt/data/shared-skills/task-graph-execution/SKILL.md` (`16.5 KB` → `~2 KB`):**
   - Винести специфічні чеклисти (Linear ID matching, WSL checkout verification, read-only endpoint audit) у `references/`.
   - У `SKILL.md` залишити короткий 4-кроковий алгоритм:
     1. Перевір існуючий граф через `kanban_graph_status`.
     2. Якщо графа ще немає — сформуй компактний DAG і подай через `kanban_graph_apply`.
     3. Не рухай проміжні вузли вручну — `gateway` сам розблокує й запустить залежні вузли.
     4. Реагуй лише на `blocked`/`failed` або фінальний вузол.
2. **Окремий read-only сервіс візуалізації (опціонально):** легкий standalone HTTP-сервіс (поза `/opt/hermes`), який відкриває `file:/opt/data/kanban.db?mode=ro` і віддає `render_graph()` як JSON/HTML для будь-якого `graph_id`.

---

## Порядок впровадження та перевірка (критерії готовності)

| Крок | Зміни | Перевірка |
|---|---|---|
| **1** | Плагін `/opt/data/plugins/kanban-graph/` (`apply_graph`, `render_graph`) + unit-тести | Тести на: цикл у DAG (відхилення), ідемпотентний повторний `apply_graph` (0 дублів), `A -> B -> C` розблокування через `complete_task` + `recompute_ready` |
| **2** | Реєстрація `kanban_graph_apply`, `kanban_graph_status` (`ctx.register_tool`) і CLI (`ctx.register_cli_command`) | `kanban_graph_apply(dry_run=True/False)` і `kanban_graph_status` проходять інтеграційний тест на тимчасовій `kanban.db` |
| **3** | Хук `kanban_task_completed` у плагіні (передача `artifacts` батька у вхід/attachment дитини) | Тест: після `complete_task(A)` дитина `B` бачить `artifacts` з `A` |
| **4** | Скорочення `/opt/data/shared-skills/task-graph-execution/SKILL.md` + перевірка wake-валідації | Пілотний запуск одного 3-вузлового графа (`A -> B -> C`) на `operator` / `coding` із перевіркою wake-валідації координатором на кожному переході |
| **5** | (Опціонально) Окремий read-only HTTP-ендпоїнт `/api/graph/<id>` поверх `kanban.db?mode=ro` | `GET /api/graph/<id>` повертає актуальний стан DAG без запису в БД |
