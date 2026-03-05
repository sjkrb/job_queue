#include <chrono>
#include <condition_variable>
#include <functional>
#include <iostream>
#include <mutex>
#include <optional>
#include <queue>
#include <string>
#include <thread>

class JobQueue {
   public:
    void push(const std::function<void(void)>& p) {
        {
            std::unique_lock<std::mutex> ulc(mutex_);
            cv_not_full_.wait(ulc, [this]() {
                return queue_.size() < max_size_ || stop_flag_;
            });

            if (stop_flag_) return;
            queue_.push(p);
        }

        cv_.notify_one();
    }

    std::optional<std::function<void(void)>> pop() {
        std::function<void(void)> val;
        {
            std::unique_lock<std::mutex> ulc(mutex_);
            cv_.wait(ulc, [this]() { return !queue_.empty() || stop_flag_; });
            if (stop_flag_ && queue_.empty()) return std::nullopt;
            val = std::move(queue_.front());
            queue_.pop();
        }

        cv_not_full_.notify_one();
        return val;
    }

    void stop() {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            stop_flag_ = true;
        }
        cv_.notify_all();
        cv_not_full_.notify_all();
    }

   private:
    std::queue<std::function<void(void)>> queue_;
    std::mutex mutex_;
    std::condition_variable cv_;
    size_t max_size_ = 5;
    std::condition_variable cv_not_full_;
    bool stop_flag_{false};
};

void producer(JobQueue& q) {
    int id = 0;

    while (id < 20) {
        auto job = []() { return 12; };

        q.push(job);

        std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }
}

void consumer(JobQueue& q) {
    while (true) {
        auto val = std::move(q.pop());

        if (val == std::nullopt) return;

        std::invoke(val.value());

        std::this_thread::sleep_for(std::chrono::milliseconds(120));
    }
}

int main() {
    JobQueue q;

    std::thread t1(producer, std::ref(q));
    std::thread c0(consumer, std::ref(q));
    std::thread c1(consumer, std::ref(q));
    std::thread c2(consumer, std::ref(q));
    std::thread c3(consumer, std::ref(q));

    t1.join();
    q.stop();
    c0.join();
    c1.join();
    c2.join();
    c3.join();
}
