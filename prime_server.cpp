#include <iostream>
#include <thread>
#include <mutex>
#include <condition_variable>
#include <queue>
#include <vector>
#include <atomic>
#include <csignal>
#include <algorithm>
#include <netinet/in.h>
#include <unistd.h>

constexpr int PORT = 9000;                     // 监听端口
constexpr long long MAX_RANGE = 100000000;    // 最大区间
constexpr int WORKER_COUNT = 4;               // worker 数量

std::atomic<bool> running(true);

struct Task {
    int client_fd;
    long long l, r;
};

// 任务队列
std::queue<Task> task_queue;
std::mutex queue_mtx;
std::condition_variable cv;

// 捕获 Ctrl+C
void signal_handler(int) {
    running = false;
    cv.notify_all();
}

// 检查素数
bool is_prime(long long n) {
    if (n < 2) return false;
    for (long long i = 2; i*i <= n; ++i)
        if (n % i == 0) return false;
    return true;
}

// worker 线程
void worker_thread() {
    while (running) {
        Task task;
        {
            std::unique_lock<std::mutex> lock(queue_mtx);
            cv.wait(lock, [] { return !task_queue.empty() || !running; });
            if (!running && task_queue.empty()) break;
            task = task_queue.front();
            task_queue.pop();
        }

        long long count = 0;
        long long l = task.l, r = task.r;
        for (long long i = l; i <= r; ++i) {
            if (is_prime(i)) count++;
        }

        std::string result = "Result: " + std::to_string(count) + "\n";
        send(task.client_fd, result.c_str(), result.size(), 0);
        close(task.client_fd); // 处理完关闭连接
    }
}

int main() {
    signal(SIGINT, signal_handler);

    // 创建监听 socket
    int listen_fd = socket(AF_INET, SOCK_STREAM, 0);
    if (listen_fd < 0) { perror("socket"); return 1; }

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = INADDR_ANY;
    addr.sin_port = htons(PORT);

    if (bind(listen_fd, (sockaddr*)&addr, sizeof(addr)) < 0) {
        perror("bind"); return 1;
    }

    if (listen(listen_fd, 128) < 0) { perror("listen"); return 1; }

    std::cout << "Prime server running on port " << PORT << "\n";

    // 启动 worker
    std::vector<std::thread> workers;
    for (int i = 0; i < WORKER_COUNT; ++i)
        workers.emplace_back(worker_thread);

    while (running) {
        sockaddr_in client_addr{};
        socklen_t client_len = sizeof(client_addr);
        int client_fd = accept(listen_fd, (sockaddr*)&client_addr, &client_len);
        if (client_fd < 0) continue;

        // 读取请求
        char buf[128];
        int n = read(client_fd, buf, sizeof(buf)-1);
        if (n <= 0) { close(client_fd); continue; }
        buf[n] = 0;

        long long l, r;
        if (sscanf(buf, "%lld %lld", &l, &r) != 2 || l > r || r - l > MAX_RANGE) {
            std::string err = "ERR invalid range\n";
            send(client_fd, err.c_str(), err.size(), 0);
            close(client_fd);
            continue;
        }

        // 入队
        {
            std::lock_guard<std::mutex> lock(queue_mtx);
            task_queue.push(Task{client_fd, l, r});
        }
        cv.notify_one();
    }

    close(listen_fd);
    cv.notify_all();
    for (auto& t : workers) t.join();

    std::cout << "Server stopped.\n";
    return 0;
}
