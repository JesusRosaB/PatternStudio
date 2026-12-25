"""Natural-language rule generation: provider protocol, prompt and validation loop.

Framework-free: nothing here imports FastAPI or ``patternstudio.api``. LLM output is untrusted;
``generate_rule`` only returns a rule that passed validation.
"""

from patternstudio.nl.generate import GenerationResult, generate_rule
from patternstudio.nl.prompt import SYSTEM_PROMPT_REFINE, SYSTEM_PROMPT_V2
from patternstudio.nl.provider import NLProvider, ProviderError, ProviderUnavailable, RuleRejected

__all__ = [
    "SYSTEM_PROMPT_REFINE",
    "SYSTEM_PROMPT_V2",
    "GenerationResult",
    "NLProvider",
    "ProviderError",
    "ProviderUnavailable",
    "RuleRejected",
    "generate_rule",
]
