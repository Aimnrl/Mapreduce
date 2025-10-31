import multiprocessing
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

def map_sort_process(chunk, queue):
    """
    Map function: Sorts a chunk of data and puts it into the IPC queue.
    This runs in a separate process.
    """
    try:
        sorted_chunk = sorted(chunk)
        # IPC: Put the sorted chunk (intermediate result) into the queue
        queue.put(sorted_chunk)
    except Exception as e:
        print(f"Error in process: {e}")
        queue.put([])

def run_sorting_multiprocessing(num_workers, data):
    """
    Runs the MapReduce-style sorting using processes.
    """
    # --- Map Phase ---
    start_map_time = time.perf_counter()

    # 1. Divide data into chunks
    chunks = chunk_data(data, num_workers)
    
    # 2. Create an IPC queue for processes to return their results
    queue = multiprocessing.Queue()
    processes = []

    # 3. Create and start a process for each chunk
    for i in range(num_workers):
        if i < len(chunks): # Ensure we don't start processes for empty chunks
            process = multiprocessing.Process(
                target=map_sort_process, 
                args=(chunks[i], queue)
            )
            processes.append(process)
            process.start()

    # 4. Collect results from the queue
    # This loop will block until all 'num_workers' results are received
    results = []
    for _ in range(len(processes)):
        results.append(queue.get())

    # 5. Wait for all map processes to complete
    for process in processes:
        process.join()
    
    end_map_time = time.perf_counter()
    map_duration = end_map_time - start_map_time

    # --- Reduce Phase ---
    start_reduce_time = time.perf_counter()

    # 1. Merge all sorted chunks
    final_sorted_list = list(heapq.merge(*results))

    end_reduce_time = time.perf_counter()
    reduce_duration = end_reduce_time - start_reduce_time
    
    return map_duration, reduce_duration, final_sorted_list

# --- Main execution and test harness ---
def main():
    sizes = [32, 131072]
    worker_counts = [1, 2, 4, 8]

    for size in sizes:
        print(f"\n--- Testing Multiprocessing Sorting with Input Size: {size} ---")
        
        # Generate random data
        try:
            data = [random.randint(0, size * 10) for _ in range(size)]
            expected_sorted = sorted(data)
        except MemoryError:
            print(f"MemoryError: Cannot allocate list of size {size}. Skipping.")
            continue
            
        print(f"Data generated ({len(data)} items).")

        for workers in worker_counts:
            print(f"  Running with {workers} worker(s)...")
            
            try:
                map_time, reduce_time, result = run_sorting_multiprocessing(workers, data)
                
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
    # This check is crucial for multiprocessing on Windows/macOS
    multiprocessing.freeze_support()
    main()
