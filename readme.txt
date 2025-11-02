===================================================================
LOGICLOCK CORE: RESILIENT Inter-Process Communication (IPC)
===================================================================

[CORE PURPOSE]
LogicLock is an infrastructure library designed for maximum stability in 
critical Python systems. It guarantees reliable data transfer between 
isolated child processes (Guardians) and the Parent process.

[PROVEN ROBUSTNESS]
* INTEGRITY: All results are validated with an SHA-256 Checksum before use.
* RESILIENCE: Guaranteed cleanup of all resources (files/shared memory) 
  even if the Guardian process crashes unexpectedly.

[QUICK USAGE]
Use the decorator to isolate your function and 'exports.KEY' to retrieve 
the result synchronously.

<<< CODE SNIPPET >>>
from logiclock.logiclock_core import isolate_export, exports

@isolate_export(key='MY_TASK')
def heavy_job():
    return 'validated result'

result = exports.MY_TASK
<<< END CODE SNIPPET >>>

[ROBUSTNESS VERIFICATION]
To run the complete suite of tests that confirms stability and guaranteed cleanup:
python resilience_test_suite.py