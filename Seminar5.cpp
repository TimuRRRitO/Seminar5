#include <iostream>
#include <vector>
#include <mutex>
#include <atomic>
#include <semaphore>
#include <thread>
#include <chrono>
#include <queue>
#include <condition_variable>
#include <random>
#include <string>

template <typename T>
class ResourcePool {
public:
    ResourcePool(std::vector<T> initial_resources)
        : resources(std::move(initial_resources)), semaphore(resources.size()) {}

    T acquire(int priority, int timeout_ms) {
        if (!semaphore.try_acquire_for(std::chrono::milliseconds(timeout_ms))) {
            ++failed_attempts;
            throw std::runtime_error("Acquire timeout");
        }

        std::unique_lock<std::mutex> lock(mtx);
        if (resources.empty()) {
            lock.unlock();
            semaphore.release();
            ++failed_attempts;
            throw std::runtime_error("No resource available");
        }
        T res = std::move(resources.back());
        resources.pop_back();
        lock.unlock();

        std::cout << std::this_thread::get_id() << " priority=" << priority << " acquired\n";
        return res;
    }

    void release(T res) {
        {
            std::lock_guard<std::mutex> lock(mtx);
            resources.push_back(std::move(res));
        }
        semaphore.release();
        std::cout << std::this_thread::get_id() << " released\n";
    }

    void add_resource(T res) {
        std::lock_guard<std::mutex> lock(mtx);
        resources.push_back(std::move(res));
        semaphore.release();
    }

    int get_failed_attempts() const {
        return failed_attempts.load();
    }

private:
    std::vector<T> resources;
    std::counting_semaphore<> semaphore;
    std::mutex mtx;
    std::atomic<int> failed_attempts{0};
};

class ParkingLot {
public:
    ParkingLot(int cap) : capacity(cap), semaphore(cap), occupied(0) {}

    void park(bool isVIP, int timeout_ms) {
        if (isVIP) {
            semaphore.acquire();
        } else {
            if (!semaphore.try_acquire_for(std::chrono::milliseconds(timeout_ms))) {
                std::cout << std::this_thread::get_id() << " (regular) timeout\n";
                return;
            }
        }

        {
            std::lock_guard<std::mutex> lock(mtx);
            ++occupied;
            std::cout << std::this_thread::get_id() << (isVIP ? " VIP" : " regular")
                      << " parked. Occupied: " << occupied << ", free: " << capacity - occupied << "\n";
        }
        std::this_thread::yield();
    }

    void leave() {
        {
            std::lock_guard<std::mutex> lock(mtx);
            --occupied;
            std::cout << std::this_thread::get_id() << " left. Occupied: " << occupied << "\n";
        }
        semaphore.release();
    }

    void set_capacity(int new_cap) {
        std::lock_guard<std::mutex> lock(mtx);
        if (new_cap > capacity) {
            for (int i = capacity; i < new_cap; ++i)
                semaphore.release();
        }
        capacity = new_cap;
    }

private:
    int capacity;
    std::counting_semaphore<> semaphore;
    std::mutex mtx;
    int occupied;
};

template <typename T>
class SemaphoreBuffer {
public:
    SemaphoreBuffer(int num_buffers, int buffer_size)
        : buffers(num_buffers, std::vector<T>()),
          empty(num_buffers, std::counting_semaphore<>(buffer_size)),
          full(num_buffers, std::counting_semaphore<>(0)),
          mtx(num_buffers) {}

    void produce(T value, int buffer_index, int timeout_ms) {
        if (!empty[buffer_index].try_acquire_for(std::chrono::milliseconds(timeout_ms))) {
            std::cout << std::this_thread::get_id() << " produce timeout\n";
            return;
        }

        {
            std::lock_guard<std::mutex> lock(mtx[buffer_index]);
            buffers[buffer_index].push_back(value);
        }

        full[buffer_index].release();
        std::cout << std::this_thread::get_id() << " produced to buffer " << buffer_index << "\n";
    }

    T consume(int buffer_index, int timeout_ms) {
        if (!full[buffer_index].try_acquire_for(std::chrono::milliseconds(timeout_ms))) {
            std::cout << std::this_thread::get_id() << " consume timeout\n";
            throw std::runtime_error("consume timeout");
        }

        T value;
        {
            std::lock_guard<std::mutex> lock(mtx[buffer_index]);
            value = buffers[buffer_index].back();
            buffers[buffer_index].pop_back();
        }

        empty[buffer_index].release();
        std::cout << std::this_thread::get_id() << " consumed from buffer " << buffer_index << "\n";
        return value;
    }

private:
    std::vector<std::vector<T>> buffers;
    std::vector<std::counting_semaphore<>> empty;
    std::vector<std::counting_semaphore<>> full;
    std::vector<std::mutex> mtx;
};

struct PrintJob {
    std::string doc;
    int priority;
    int duration_ms;
    bool operator<(const PrintJob& other) const {
        return priority < other.priority;
    }
};

class PrinterQueue {
public:
    PrinterQueue(int n) : semaphore(n) {}

    void printJob(std::string doc, int priority, int timeout_ms) {
        if (!semaphore.try_acquire_for(std::chrono::milliseconds(timeout_ms))) {
            std::cout << std::this_thread::get_id() << " priority=" << priority << " timeout\n";
            return;
        }

        std::cout << std::this_thread::get_id() << " priority=" << priority << " printing: " << doc << "\n";
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
        semaphore.release();
        std::cout << std::this_thread::get_id() << " done\n";
    }

private:
    std::counting_semaphore<> semaphore;
    std::mutex mtx;
};

struct Task {
    int id;
    int required_slots;
    int duration_ms;
    int priority;

    bool operator<(const Task& other) const {
        return priority < other.priority;
    }

    void execute() {
        std::this_thread::sleep_for(std::chrono::milliseconds(duration_ms));
    }
};

class TaskScheduler {
public:
    TaskScheduler(int total_slots, int num_workers)
        : resource_semaphore(total_slots), completed_tasks(0) {
        for (int i = 0; i < num_workers; ++i) {
            std::thread([this] { worker(); }).detach();
        }
    }

    void submit(Task task) {
        {
            std::lock_guard<std::mutex> lock(queue_mutex);
            task_queue.push(task);
        }
    }

    void worker() {
        while (true) {
            Task task;
            {
                std::lock_guard<std::mutex> lock(queue_mutex);
                if (task_queue.empty()) {
                    std::this_thread::yield();
                    continue;
                }
                task = task_queue.top();
                task_queue.pop();
            }

            resource_semaphore.acquire();

            std::cout << std::this_thread::get_id() << " executing task " << task.id
                      << " (slots=" << task.required_slots << ")\n";
            task.execute();
            std::cout << std::this_thread::get_id() << " finished task " << task.id << "\n";

            resource_semaphore.release();
            ++completed_tasks;
        }
    }

    int get_completed() const { return completed_tasks.load(); }

private:
    std::priority_queue<Task> task_queue;
    std::counting_semaphore<> resource_semaphore;
    std::mutex queue_mutex;
    std::atomic<int> completed_tasks;
};

struct FileChunk {
    int chunk_id;
    int file_id;
    size_t size;

    void download() {
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }
};

class FileDownload {
public:
    FileDownload(int fid, int num_chunks) : file_id(fid), downloaded_chunks(0) {
        for (int i = 0; i < num_chunks; ++i)
            chunks.push_back({i, fid, 1024});
    }

    bool is_complete() const {
        return downloaded_chunks.load() == chunks.size();
    }

    void mark_chunk_downloaded() {
        ++downloaded_chunks;
    }

    int get_file_id() const { return file_id; }
    const std::vector<FileChunk>& get_chunks() const { return chunks; }

private:
    int file_id;
    std::vector<FileChunk> chunks;
    std::atomic<int> downloaded_chunks;
};

class DownloadManager {
public:
    DownloadManager(int max_files, int max_chunks)
        : active_downloads(max_files), chunk_downloads(max_chunks), completed_files(0) {
        for (int i = 0; i < 4; ++i) {
            std::thread([this] { download_worker(); }).detach();
        }
    }

    void add_file(FileDownload file) {
        for (const auto& chunk : file.get_chunks()) {
            std::lock_guard<std::mutex> lock(queue_mutex);
            chunk_queue.push(chunk);
        }
    }

    void download_worker() {
        while (true) {
            FileChunk chunk;
            {
                std::lock_guard<std::mutex> lock(queue_mutex);
                if (chunk_queue.empty()) {
                    std::this_thread::yield();
                    continue;
                }
                chunk = chunk_queue.front();
                chunk_queue.pop();
            }

            active_downloads.acquire();
            chunk_downloads.acquire();

            std::cout << std::this_thread::get_id() << " downloading file " << chunk.file_id
                      << " chunk " << chunk.chunk_id << "\n";
            chunk.download();
            std::cout << std::this_thread::get_id() << " done chunk " << chunk.chunk_id << "\n";

            chunk_downloads.release();
            active_downloads.release();
        }
    }

private:
    std::queue<FileChunk> chunk_queue;
    std::counting_semaphore<> active_downloads;
    std::counting_semaphore<> chunk_downloads;
    std::mutex queue_mutex;
    std::atomic<int> completed_files;
};

int main() {
    return 0;
}