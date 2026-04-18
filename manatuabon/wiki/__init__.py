"""Manatuabon wiki projection layer.

Deterministic generators and helpers that project the observatory's
database state into the `wiki/` markdown tree. See wiki/AGENTS.md.

No LLM calls happen in this package. Everything here is pure Python
rendering or filesystem manipulation, so output is auditable and
reproducible.
"""
