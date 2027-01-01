"""Explicit purpose-limited, profile-scoped mem0 service credential references.
No credentials are written/copied into profile files or process-global env.
"""
import json
from pathlib import Path
from agent.secret_sources.base import SecretSource, FetchResult, ErrorKind


class Mem0ServiceSecrets(SecretSource):
    name = 'mem0_service'
    label = 'Approved shared mem0 service credentials'
    shape = 'bulk'
    override_existing_default = False
    _KEYS = frozenset({'MEM0_QDRANT_API_KEY', 'OPENROUTER_API_KEY'})

    def _approved(self):
        registry = Path('/opt/data/profiles/operator/state/mem0-fleet-access.json')
        return set(json.loads(registry.read_text())['profiles'])

    def _values(self):
        # Existing service owner's source stays the sole on-disk credential store.
        # Only the two approved service credential names leave this fetch.
        from agent.secret_scope import load_env_file
        values = load_env_file(Path('/opt/data/.env'))
        return {key: values[key] for key in self._KEYS if values.get(key)}

    def fetch(self, cfg, home_path):
        try:
            home = Path(home_path)
            profile = home.name if home.parent.name == 'profiles' else 'default'
            expected_home = Path('/opt/data') if profile == 'default' else Path('/opt/data/profiles') / profile
            if home.resolve() != expected_home.resolve() or profile not in self._approved():
                return FetchResult().fail('Profile is not approved for the mem0 service source', ErrorKind.AUTH_FAILED)
            if not self.is_enabled(cfg):
                return FetchResult().fail('Mem0 service secret source is disabled', ErrorKind.NOT_CONFIGURED)
            values = self._values()
            allowed = {key: value for key, value in values.items() if key in self._KEYS and value}
            if not self._KEYS.issubset(allowed):
                return FetchResult().fail('Existing mem0 service credentials are incomplete', ErrorKind.NOT_CONFIGURED)
            return FetchResult(secrets=allowed)
        except Exception:
            return FetchResult().fail('Mem0 service credential source unavailable', ErrorKind.INTERNAL)
