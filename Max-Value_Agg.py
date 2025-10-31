import threading
import time
import random
import math

# --- Shared State ---
# This lock will protect our single shared value
lock = threading.Lock()
# This list acts as our mutable "shared memory" holding one integer.
# We use a list so all threads can modify the *same* object.
# A simple 'global_max_val = 0' would not work as integers are immutable.
global_max_container = [-1] 
# --------------------

def chunk_data(data, num_chunks):
    """Splits a list into a specified number of chunks."""
    chunk_size = math.ceil(len(data) / num_chunks)
    chunks = []
    for i in range(0, len(data), chunk_size):
        chunks.append(data[i:i + chunk_size])
    return chunks

def map_find_max_thread(chunk):
    """
    Map function: Finds the local max of a chunk and attempts to update
    the global max in a thread-safe way.
    """
    try:
        if not chunk:
            return
            
        # 1. Find local maximum
        local_max = max(chunk)
        
        # 2. Acquire lock to safely access shared memory
        with lock:
            # 3. Read current global max
            current_global_max = global_max_container[0]
            
            # 4. Compare and write *only if* local max is larger
            if local_max > current_global_max:
                global_max_container[0] = local_max
                
        # 5. Lock is automatically released
        
    except Exception as e:
        print(f"Error in thread: {e}")

def run_max_value_threading(num_workers, data):
    """
    Runs the MapReduce-style max value aggregation using threads.
    """
    # Reset shared memory for this run
    global_max_container[0] = -1 

    # --- Map Phase ---
    start_time = time.perf_counter()

    # 1. Divide data into chunks
    chunks = chunk_data(data, num_workers)
    threads = []

    # 2. Create and start a thread for each chunk
    for i in range(num_workers):
        if i < len(chunks):
            thread = threading.Thread(
                target=map_find_max_thread, 
                args=(chunks[i],)
            )
            threads.append(thread)
            thread.start()

    # 3. Wait for all map threads to complete
    for thread in threads:
        thread.join()
    
    # --- Reduce Phase ---
    # The "reduce" phase is trivial: just read the final value from
    # the shared memory after all mappers are done.
    final_max_value = global_max_container[0]
    
    end_time = time.perf_counter()
    total_duration = end_time - start_time
    
    return total_duration, final_max_value

# --- Main execution and test harness ---
def main():
    sizes = [32, 131072]
    worker_counts = [1, 2, 4, 8]

    for size in sizes:
        print(f"\n--- Testing Threaded Max-Value with Input Size: {size} ---")
        
        try:
            data = [random.randint(0, size * 10) for _ in range(size)]
            expected_max = max(data)
        except MemoryError:
            print(f"MemoryError: Cannot allocate list of size {size}. Skipping.")
            continue
            
        print(f"Data generated ({len(data)} items). Correct max: {expected_max}")

        for workers in worker_counts:
            print(f"  Running with {workers} worker(s)...")
            
            try:
                total_time, result = run_max_value_threading(workers, data)
                
                # Correctness Check
                is_correct = (result == expected_max)
                
                print(f"    Total Time:  {total_time:.6f} s")
                print(f"    Found Max:   {result}")
                print(f"    Correctness: {'PASS' if is_correct else 'FAIL'}")
                assert is_correct, "The max value result is incorrect!"

            except Exception as e:
                print(f"    An error occurred with {workers} workers: {e}")

if __name__ == "__main__":
    main()
