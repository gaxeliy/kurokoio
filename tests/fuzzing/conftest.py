import os

from hypothesis import settings

if os.environ.get("HYPOTHESIS_FUZZ_LONG"):
    settings.register_profile(
        "ci",
        max_examples=10_000,
        stateful_step_count=200,
        deadline=5000,
    )
    settings.load_profile("ci")
