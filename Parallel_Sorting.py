import threading
import time
import random
import heapq
import math

def chunk_data(data, num_chunks):
    """Splits a list into a specified number of chunks."""
    chunk_size = math.ceil(len(data) / num_chunks)
    chunks = []
    for i in range(0, len(data), chunk_size):
        chunks.append(data[i:i + chunk_size])
    return chunks

def map_sort_thread(chunk, results, index):
    """
    Map function: Sorts a chunk of data and stores it in the results list.
    This runs in a separate thread.
    """
    try:
        # Use Python's built-in sort (Timsort), which is highly optimized
        sorted_chunk = sorted(chunk)
        results[index] = sorted_chunk
    except Exception as e:
        print(f"Error in thread {index}: {e}")
        results[index] = []

def run_sorting_threading(num_workers, data):
    """
    Runs the MapReduce-style sorting using threads.
    """
    # --- Map Phase ---
    start_map_time = time.perf_counter()

    # 1. Divide data into chunks for each worker
    chunks = chunk_data(data, num_workers)
    
    # This list will hold the sorted chunks (our "intermediate key-value pairs")
    # We pre-allocate to avoid race conditions on 'append'
    results = [None] * num_workers
    threads = []

    # 2. Create and start a thread for each chunk
    for i in range(num_workers):
        if i < len(chunks): # Ensure we don't start threads for empty chunks
            thread = threading.Thread(
                target=map_sort_thread, 
                args=(chunks[i], results, i)
            )
            threads.append(thread)
            thread.start()

    # 3. Wait for all map threads to complete
    for thread in threads:
        thread.join()
    
    end_map_time = time.perf_counter()
    map_duration = end_map_time - start_map_time

    # --- Reduce Phase ---
    start_reduce_time = time.perf_counter()

    # 1. Merge all sorted chunks into a single sorted list
    # heapq.merge is a generator, so we wrap it in list() to execute
    final_sorted_list = list(heapq.merge(*results))

    end_reduce_time = time.perf_counter()
    reduce_duration = end_reduce_time - start_reduce_time
    
    return map_duration, reduce_duration, final_sorted_list

# --- Main execution and test harness ---
def main():
    sizes = [32, 131072]
    worker_counts = [1, 2, 4, 8]

    for size in sizes:
        print(f"\n--- Testing Threaded Sorting with Input Size: {size} ---")
        
        # Generate random data
        try:
            data = [random.randint(0, size * 10) for _ in range(size)]
            # Create a copy for verification
            expected_sorted = sorted(data)
        except MemoryError:
            print(f"MemoryError: Cannot allocate list of size {size}. Skipping.")
            continue
            
        print(f"Data generated ({len(data)} items).")

        for workers in worker_counts:
            print(f"  Running with {workers} worker(s)...")
            
            try:
                map_time, reduce_time, result = run_sorting_threading(workers, data)
                
                # Correctness Check
                is_correct = (result == expected_sorted)
                
                print(f"    Map Time:    {map_time:.6f} s")
                print(f"    Reduce Time: {reduce_time:.6f} s")
                print(f"    Total Time:  {(map_time + reduce_time):.6f} s")
                print(f"    Correctness: {'PASS' if is_correct else 'FAIL'}")
                assert is_correct, "The sorted result is incorrect!"

            except Exception as e:
                print(f"    An error occurred with {workers} workers: {e}")

if __name__ == "__main__":
    main()
