"""Engine warnings are expected in failure-injection tests; keep test output readable."""

import logging

logging.getLogger("trader").setLevel(logging.CRITICAL)
