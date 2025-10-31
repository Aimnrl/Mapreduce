import multiprocessing
import time
import random
import math

def chunk_data(data, num_chunks):
    """Splits a list into a specified number of chunks."""
    chunk_size = math.ceil(len(data) / num_chunks)
    chunks = []
    for i in range(0, len(data), chunk_size):
        chunks.append(data[i:i + chunk_size])
    return chunks

def map_find_max_process(chunk, shared_max, lock):
    """
    Map function: Finds the local max of a chunk and attempts to update
    the shared Value in a process-safe way.
    """
    try:
        if not chunk:
            return
            
        # 1. Find local maximum
        local_max = max(chunk)
        
        # 2. Acquire lock to safely access shared memory
        with lock:
            # 3. Read current global max from the shared Value
            current_global_max = shared_max.value
            
            # 4. Compare and write *only if* local max is larger
            if local_max > current_global_max:
                shared_max.value = local_max
                
        # 5. Lock is automatically released
        
    except Exception as e:
        print(f"Error in process: {e}")

def run_max_value_multiprocessing(num_workers, data):
    """
    Runs the MapReduce-style max value aggregation using processes.
    """
    
    # --- Shared State Setup ---
    # 'i' for signed integer. This is our shared memory buffer of one value.
    shared_max = multiprocessing.Value('i', -1)
    # This lock will protect the shared Value
    lock = multiprocessing.Lock()
    # --------------------------

    # --- Map Phase ---
    start_time = time.perf_counter()

    # 1. Divide data into chunks
    chunks = chunk_data(data, num_workers)
    processes = []

    # 2. Create and start a process for each chunk
    for i in range(num_workers):
        if i < len(chunks):
            process = multiprocessing.Process(
                target=map_find_max_process, 
                args=(chunks[i], shared_max, lock) # Pass shared memory and lock
            )
            processes.append(process)
            process.start()

    # 3. Wait for all map processes to complete
    for process in processes:
        process.join()
    
    # --- Reduce Phase ---
    # The "reduce" phase: read the final value from shared memory.
    final_max_value = shared_max.value
    
    end_time = time.perf_counter()
    total_duration = end_time - start_time
    
    return total_duration, final_max_value

# --- Main execution and test harness ---
def main():
    sizes = [32, 131072]
    worker_counts = [1, 2, 4, 8]

    for size in sizes:
        print(f"\n--- Testing Multiprocessing Max-Value with Input Size: {size} ---")
        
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
                total_time, result = run_max_value_multiprocessing(workers, data)
                
                # Correctness Check
                is_correct = (result == expected_max)
                
                print(f"    Total Time:  {total_time:.6f} s")
                print(f"    Found Max:   {result}")
                print(f"    Correctness: {'PASS' if is_correct else 'FAIL'}")
                assert is_correct, "The max value result is incorrect!"

            except Exception as e:
                print(f"    An error occurred with {workers} workers: {e}")

if __name__ == "__main__":
    # This check is crucial for multiprocessing on Windows/macOS
    multiprocessing.freeze_support()
    main()
