import sys
import logging
import time
from typing import Any
import math

# --- LogicLock API and Internal Inspection Imports ---
from logiclock.logiclock_core import isolate_export, exports, set_log_level
# We import internal structures to verify resource cleanup (the most critical check)
from logiclock.logiclock_core import _ACTIVE_EVENTS, _ACTIVE_FLAGS, _ACTIVE_CHECKSUM_ARRAYS, _ACTIVE_PATH_ARRAYS

# --- LOGGING CONFIGURATION ---
def configure_logging():
    """Sets LogicLock logger to DEBUG for full visibility of IPC flow during testing."""
    handler = logging.StreamHandler(sys.stdout)
    formatter = logging.Formatter('%(asctime)s - %(levelname)s - %(name)s - %(message)s')
    handler.setFormatter(formatter)
    
    logiclock_logger = logging.getLogger('logiclock')
    logiclock_logger.setLevel(logging.DEBUG) 
    logiclock_logger.addHandler(handler)
    
    set_log_level('DEBUG') 
    print("\n--- LOGGING CONFIGURED (LEVEL DEBUG) ---")

# --- RESILIENCE TEST FUNCTIONS (Top-level definition required for multiprocessing) ---

@isolate_export(key='T1_CRASH_CLEANUP')
def t1_crash_guardian_on_purpose():
    """TEST 1: Simulates a catastrophic process failure (Guardian crash) 
    BEFORE any shared flag is set, to test GUARANTEED RESOURCE CLEANUP."""
    print(f"\n[T1_CRASH_CLEANUP] Guardian: Initiating high-risk execution...")
    time.sleep(0.5) 
    raise RuntimeError("INTENTIONAL FAILURE: Guardian Logic Crashed!")
    
    
@isolate_export(key='T2_INTEGRITY_VIOL')
def t2_write_data_ok():
    """
    TEST 2: Writes clean data and a correct checksum. 
    This allows the Parent process to corrupt the temporary file BEFORE final read.
    """
    print(f"\n[T2_INTEGRITY_VIOL] Guardian: Writing clean data and correct checksum.")
    return "Clean Data Payload"


@isolate_export(key='T3_LARGE_DATA')
def t3_return_huge_data(size_mb: int):
    """TEST 3: Stresses serialization and file transfer limits with large data payloads."""
    num_elements = int(size_mb * 1024 * 1024 / 8)
    
    print(f"\n[T3_LARGE_DATA] Guardian: Creating large list of {size_mb}MB...")
    large_list = [math.pi * i for i in range(num_elements)]
    
    print(f"[T3_LARGE_DATA] Guardian: Serializing and returning {len(large_list)} elements.")
    return large_list

# --- MAIN TEST SUITE EXECUTION ---

def run_test_suite():
    configure_logging()
    
    # --- TEST 1: GUARANTEED CLEANUP ---
    print("\n\n#################################################################")
    print("TEST 1: GUARANTEED CLEANUP (RESILIENCE AGAINST CHILD PROCESS CRASH)")
    print("#################################################################")
    
    key_t1 = 'T1_CRASH_CLEANUP'
    p1 = t1_crash_guardian_on_purpose()
    
    try:
        print("\nParent: Attempting exports.T1_CRASH_CLEANUP access (Expecting Timeout)...")
        _ = exports.T1_CRASH_CLEANUP
        
    except TimeoutError as e:
        print(f"\n[TEST 1 RESULT: SUCCESS] 🛡️ Parent timed out as expected: {e}")
        
    finally:
        p1.join(timeout=1)
        final_resources_t1 = key_t1 in _ACTIVE_EVENTS
        print(f"Final Resource State [T1] (Expected False): {final_resources_t1}")
        if not final_resources_t1:
            print("✅ CLEANUP TEST PASSED.")

    # --- TEST 2: DATA INTEGRITY VIOLATION ---
    print("\n\n#################################################################")
    print("TEST 2: DATA INTEGRITY VIOLATION (EXTERNAL FILE CORRUPTION)")
    print("#################################################################")
    
    key_t2 = 'T2_INTEGRITY_VIOL'
    p2 = t2_write_data_ok() 
    time.sleep(1) # Give Guardian time to write path and checksum

    temp_file_path = ''
    try:
        # Locate and corrupt the temporary file from the Parent process
        temp_file_path = _ACTIVE_PATH_ARRAYS[key_t2].value.decode('utf-8').strip('\x00')
        with open(temp_file_path, 'r+b') as f:
            f.write(b'FILE IS CORRUPTED NOW!!!')
        print("Parent: SUCCESSFULLY CORRUPTED FILE CONTENT.")
        
    except Exception as e:
        print(f"\nParent: UNEXPECTED ERROR during corruption stage: {e}")
        
    # Attempt access (Expecting Checksum failure)
    try:
        print("Parent: Attempting exports.T2_INTEGRITY_VIOL access (Expecting RuntimeError)...")
        _ = exports.T2_INTEGRITY_VIOL
        
        print("\n[TEST 2 RESULT: UNEXPECTED SUCCESS] ❌ Integrity check was bypassed!")
        
    except RuntimeError as e:
        if "Checksum verification failed" in str(e):
            print(f"\n[TEST 2 RESULT: SUCCESS] 🛡️ Checksum verification failed as expected: {e}")
        else:
            print(f"\n[TEST 2 RESULT: UNEXPECTED FAILURE] ❌ Wrong RuntimeError raised: {e}")
            
    finally:
        p2.join(timeout=1)
        final_resources_t2 = key_t2 in _ACTIVE_EVENTS
        print(f"Final Resource State [T2] (Expected False): {final_resources_t2}")
        if not final_resources_t2:
            print("✅ CLEANUP TEST PASSED.")

    # --- TEST 3: LARGE DATA TRANSFER ---
    print("\n\n#################################################################")
    print("TEST 3: LARGE DATA TRANSFER (5MB)")
    print("#################################################################")
    
    key_t3 = 'T3_LARGE_DATA'
    p3 = t3_return_huge_data(5)
    
    try:
        print(f"\nParent: Attempting exports.T3_LARGE_DATA access (Expecting Success)...")
        result_list = exports.T3_LARGE_DATA
        
        if len(result_list) > 100000:
            print(f"\n[TEST 3 RESULT: SUCCESS] 🛡️ Large data transfer successful. Result size: {len(result_list)} elements.")
        else:
            print(f"\n[TEST 3 RESULT: FAILURE] ❌ Data transfer failed or result was too small.")
        
    except Exception as e:
        print(f"\n[TEST 3 RESULT: FAILURE] ❌ Unexpected error during large transfer: {e}")

    finally:
        p3.join(timeout=1)
        final_resources_t3 = key_t3 in _ACTIVE_EVENTS
        print(f"Final Resource State [T3] (Expected False): {final_resources_t3}")
        if not final_resources_t3:
            print("✅ CLEANUP TEST PASSED.")
            
    print("\n\n=================================================================\n")


if __name__ == '__main__':
    run_test_suite()