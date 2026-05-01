// ═══════════════════════════════════════════════════════════════════════════
//  HIGH-PERFORMANCE THREAD-SAFE TASK SCHEDULER  —  Single-file demo
//  C++17 required.
//
//  ▶ Online:  paste into https://www.onlinegdb.com/  (select C++17, click Run)
//  ▶ Linux:   g++ -std=c++17 -O2 -pthread single_file_demo.cpp -o sched && ./sched
//  ▶ Windows: g++ -std=c++17 -O2 single_file_demo.cpp -o sched.exe && sched.exe
// ═══════════════════════════════════════════════════════════════════════════
#include <vector>
#include <thread>
#include <mutex>
#include <condition_variable>
#include <functional>
#include <future>
#include <queue>
#include <atomic>
#include <chrono>
#include <string>
#include <sstream>
#include <iomanip>
#include <iostream>
#include <optional>
#include <array>
#include <cassert>
#include <type_traits>
#include <random>
#include <stdexcept>

using namespace std::chrono_literals;

// ╔══════════════════════════════════════════════════════════════════════════╗
// ║  1. TASK — wraps any callable with a priority and a timestamp            ║
// ╚══════════════════════════════════════════════════════════════════════════╝
enum class Priority : int { LOW=0, NORMAL=1, HIGH=2, CRITICAL=3 };

inline const char* pname(Priority p) {
    switch(p){
        case Priority::LOW:      return "LOW     ";
        case Priority::NORMAL:   return "NORMAL  ";
        case Priority::HIGH:     return "HIGH    ";
        case Priority::CRITICAL: return "CRITICAL";
        default:                 return "UNKNOWN ";
    }
}

struct Task {
    inline static std::atomic<int> counter{0};
    int   id;
    std::string name;
    Priority    priority;
    std::function<void()> func;
    std::chrono::steady_clock::time_point submit_time;

    Task(): id(0), priority(Priority::NORMAL){}
    Task(std::string n, Priority p, std::function<void()> f)
        : id(++counter), name(std::move(n)), priority(p), func(std::move(f))
        , submit_time(std::chrono::steady_clock::now()) {}

    // max-heap: higher priority → greater → pops first
    bool operator<(const Task& o) const {
        if(priority != o.priority)
            return static_cast<int>(priority) < static_cast<int>(o.priority);
        return submit_time > o.submit_time; // FIFO within priority
    }
};

// ╔══════════════════════════════════════════════════════════════════════════╗
// ║  2. METRICS — thread-safe execution statistics                           ║
// ╚══════════════════════════════════════════════════════════════════════════╝
class Metrics {
public:
    std::atomic<uint64_t> submitted{0}, completed{0}, failed{0};

    void record(int id, const std::string& name, const char* prio,
                double wait_ms, double exec_ms){
        std::lock_guard<std::mutex> lk(m_);
        rows_.push_back({id, name, prio, wait_ms, exec_ms});
        tex_ += exec_ms;  twait_ += wait_ms;
        if(exec_ms > peak_) peak_ = exec_ms;
    }

    std::string report() const {
        std::lock_guard<std::mutex> lk(m_);
        auto done = completed.load();
        std::ostringstream o; o<<std::fixed<<std::setprecision(3);
        o<<"\n╔══════════════════════════════════════╗\n";
        o<<"║       METRICS REPORT                 ║\n";
        o<<"╠══════════════════════════════════════╣\n";
        o<<"║  Submitted : "<<std::setw(8)<<submitted.load()<<"                  ║\n";
        o<<"║  Completed : "<<std::setw(8)<<done<<"                  ║\n";
        o<<"║  Failed    : "<<std::setw(8)<<failed.load()<<"                  ║\n";
        if(done>0){
            o<<"╠══════════════════════════════════════╣\n";
            o<<"║  Avg exec  : "<<std::setw(8)<<tex_/done<<" ms               ║\n";
            o<<"║  Avg wait  : "<<std::setw(8)<<twait_/done<<" ms               ║\n";
            o<<"║  Peak exec : "<<std::setw(8)<<peak_<<" ms               ║\n";
        }
        o<<"╚══════════════════════════════════════╝\n";
        return o.str();
    }

    std::string task_log(size_t n=20) const {
        std::lock_guard<std::mutex> lk(m_);
        std::ostringstream o; o<<std::fixed<<std::setprecision(3);
        o<<"\n  ID  Priority    Name                        Wait(ms) Exec(ms)\n";
        o<<  "  ─── ────────── ──────────────────────────  ──────── ────────\n";
        size_t s = rows_.size()>n ? rows_.size()-n : 0;
        for(size_t i=s;i<rows_.size();++i){
            const auto&r=rows_[i];
            o<<"  "<<std::setw(3)<<r.id<<" "<<std::setw(10)<<r.prio
             <<" "<<std::setw(28)<<std::left<<r.name<<std::right
             <<"  "<<std::setw(8)<<r.wait_ms
             <<"  "<<std::setw(8)<<r.exec_ms<<"\n";
        }
        return o.str();
    }

private:
    struct Row{ int id; std::string name,prio; double wait_ms,exec_ms; };
    mutable std::mutex m_;
    std::vector<Row>   rows_;
    double tex_{0}, twait_{0}, peak_{0};
};

// ╔══════════════════════════════════════════════════════════════════════════╗
// ║  3. LOCK-FREE MPMC QUEUE — Vyukov ring buffer (no mutex at all!)         ║
// ╚══════════════════════════════════════════════════════════════════════════╝
template<typename T, size_t Cap=4096>
class LockFreeQueue {
    static_assert((Cap&(Cap-1))==0,"Cap must be power of 2");
    struct Slot{ alignas(64) std::atomic<size_t> seq; T data; };
    alignas(64) std::array<Slot,Cap> s_;
    alignas(64) std::atomic<size_t>  head_{0}, tail_{0};
public:
    LockFreeQueue(){ for(size_t i=0;i<Cap;++i) s_[i].seq.store(i,std::memory_order_relaxed); }

    bool try_push(T v){
        size_t pos=tail_.load(std::memory_order_relaxed);
        for(;;){
            auto& sl=s_[pos&(Cap-1)];
            size_t seq=sl.seq.load(std::memory_order_acquire);
            auto diff=static_cast<intptr_t>(seq)-static_cast<intptr_t>(pos);
            if(diff==0){
                if(tail_.compare_exchange_weak(pos,pos+1,std::memory_order_relaxed)){
                    sl.data=std::move(v);
                    sl.seq.store(pos+1,std::memory_order_release);
                    return true;
                }
            } else if(diff<0) return false;
            else pos=tail_.load(std::memory_order_relaxed);
        }
    }

    std::optional<T> try_pop(){
        size_t pos=head_.load(std::memory_order_relaxed);
        for(;;){
            auto& sl=s_[pos&(Cap-1)];
            size_t seq=sl.seq.load(std::memory_order_acquire);
            auto diff=static_cast<intptr_t>(seq)-static_cast<intptr_t>(pos+1);
            if(diff==0){
                if(head_.compare_exchange_weak(pos,pos+1,std::memory_order_relaxed)){
                    T val=std::move(sl.data);
                    sl.seq.store(pos+Cap,std::memory_order_release);
                    return val;
                }
            } else if(diff<0) return std::nullopt;
            else pos=head_.load(std::memory_order_relaxed);
        }
    }

    bool empty()const{ return head_.load(std::memory_order_relaxed)>=tail_.load(std::memory_order_relaxed); }
    size_t size()const{
        auto t=tail_.load(std::memory_order_relaxed), h=head_.load(std::memory_order_relaxed);
        return t>h?t-h:0;
    }
};

// ╔══════════════════════════════════════════════════════════════════════════╗
// ║  4. THREAD POOL — priority scheduling, futures, CPU affinity, shutdown   ║
// ╚══════════════════════════════════════════════════════════════════════════╝
class ThreadPool {
public:
    explicit ThreadPool(size_t n, bool affinity=false): stop_(false), active_(0){
        size_t hw=std::max(1u,std::thread::hardware_concurrency());
        for(size_t i=0;i<n;++i)
            workers_.emplace_back([this,i,hw,affinity]{
                if(affinity) pin(i%hw);
                loop();
            });
        std::cout<<"[Pool] "<<n<<" workers started"
                 <<(affinity?" (CPU affinity ON)":"")<<"\n";
    }
    ~ThreadPool(){ shutdown(); }

    // Submit with future (supports return values)
    template<typename F, typename... Args>
    auto submit(std::string name, Priority p, F&& f, Args&&... args)
        -> std::future<std::invoke_result_t<F,Args...>>
    {
        using R = std::invoke_result_t<F,Args...>;
        auto pr = std::make_shared<std::promise<R>>();
        auto ft = pr->get_future();
        auto fn = [pr, f=std::forward<F>(f),
                   t=std::make_tuple(std::forward<Args>(args)...)]() mutable {
            try{
                if constexpr(std::is_void_v<R>){ std::apply(f,t); pr->set_value(); }
                else pr->set_value(std::apply(f,t));
            } catch(...){ pr->set_exception(std::current_exception()); }
        };
        push(std::move(name),p,std::move(fn));
        return ft;
    }

    // Fire-and-forget
    void enqueue(std::string name, Priority p, std::function<void()> fn){
        push(std::move(name),p,std::move(fn));
    }

    void wait_all(){
        std::unique_lock<std::mutex> lk(mtx_);
        idle_.wait(lk,[this]{ return heap_.empty()&&active_.load()==0; });
    }

    void shutdown(){
        { std::lock_guard<std::mutex> lk(mtx_); if(stop_) return; stop_=true; }
        cv_.notify_all();
        for(auto& w:workers_) if(w.joinable()) w.join();
    }

    const Metrics& metrics() const { return met_; }
    size_t thread_count()    const { return workers_.size(); }

private:
    void push(std::string name, Priority p, std::function<void()> fn){
        { std::lock_guard<std::mutex> lk(mtx_);
          if(stop_) throw std::runtime_error("pool stopped");
          heap_.push_back(Task(std::move(name),p,std::move(fn)));
          std::push_heap(heap_.begin(),heap_.end());
          met_.submitted.fetch_add(1,std::memory_order_relaxed); }
        cv_.notify_one();
    }

    void loop(){
        while(true){
            Task t;
            { std::unique_lock<std::mutex> lk(mtx_);
              cv_.wait(lk,[this]{ return stop_||!heap_.empty(); });
              if(stop_&&heap_.empty()) return;
              std::pop_heap(heap_.begin(),heap_.end());
              t=std::move(heap_.back()); heap_.pop_back();
              active_.fetch_add(1,std::memory_order_relaxed); }

            double wait=std::chrono::duration<double,std::milli>(
                std::chrono::steady_clock::now()-t.submit_time).count();
            auto t0=std::chrono::steady_clock::now();
            try{ t.func(); met_.completed.fetch_add(1,std::memory_order_relaxed); }
            catch(...){ met_.failed.fetch_add(1,std::memory_order_relaxed); }
            double exec=std::chrono::duration<double,std::milli>(
                std::chrono::steady_clock::now()-t0).count();

            met_.record(t.id, t.name, pname(t.priority), wait, exec);
            active_.fetch_sub(1,std::memory_order_relaxed);
            idle_.notify_all();
        }
    }

    static void pin(size_t cpu){
#ifdef _WIN32
        SetThreadAffinityMask(GetCurrentThread(),(DWORD_PTR)(1ULL<<cpu));
#elif defined(__linux__)
        cpu_set_t cs; CPU_ZERO(&cs); CPU_SET(cpu,&cs);
        pthread_setaffinity_np(pthread_self(),sizeof(cs),&cs);
#endif
    }

    std::vector<std::thread> workers_;
    std::vector<Task>        heap_;
    mutable std::mutex       mtx_;
    std::condition_variable  cv_, idle_;
    std::atomic<bool>        stop_;
    std::atomic<int>         active_;
    Metrics                  met_;
};

// ═══════════════════════════════════════════════════════════════════════════
//  DEMO / TESTS
// ═══════════════════════════════════════════════════════════════════════════
static void banner(const char* t){
    std::cout<<"\n── "<<t<<" ─────────────────────────────────────────\n";
}
static void ok(const std::string& m){ std::cout<<"  ✔ "<<m<<"\n"; }

int main(){
    std::cout<<"╔══════════════════════════════════════════╗\n"
             <<"║  THREAD-SAFE PRIORITY TASK SCHEDULER     ║\n"
             <<"║  C++17  •  Lock-Free MPMC  •  CPU Affinity║\n"
             <<"╚══════════════════════════════════════════╝\n";

    // ── Test 1: Priority ordering ──────────────────────────────────────────
    banner("TEST 1 — Priority Ordering (1 worker, deterministic)");
    {
        ThreadPool pool(1);
        std::this_thread::sleep_for(5ms);
        std::vector<std::string> order; std::mutex om;
        auto mk=[&](const char* n, Priority p){
            pool.enqueue(n,p,[&,n]{ std::lock_guard<std::mutex> l(om); order.push_back(n);
                                     std::cout<<"  ran: ["<<n<<"]\n"; });
        };
        mk("LOW-1",     Priority::LOW);
        mk("LOW-2",     Priority::LOW);
        mk("NORMAL-1",  Priority::NORMAL);
        mk("HIGH-1",    Priority::HIGH);
        mk("CRITICAL-1",Priority::CRITICAL);
        mk("HIGH-2",    Priority::HIGH);
        pool.wait_all(); pool.shutdown();
        auto idx=[&](const std::string& s){ for(size_t i=0;i<order.size();++i) if(order[i]==s) return (int)i; return -1; };
        assert(idx("CRITICAL-1")<idx("HIGH-1")); assert(idx("HIGH-1")<idx("NORMAL-1")); assert(idx("NORMAL-1")<idx("LOW-1"));
        ok("CRITICAL → HIGH → NORMAL → LOW  (correct order)");
    }

    // ── Test 2: Futures ────────────────────────────────────────────────────
    banner("TEST 2 — Futures & Return Values");
    {
        ThreadPool pool(4);
        auto fib=[](int n)->long long{ long long a=0,b=1; for(int i=0;i<n;++i){auto t=a+b;a=b;b=t;} return a; };
        auto f10=pool.submit("fib(10)",Priority::NORMAL,fib,10);
        auto f20=pool.submit("fib(20)",Priority::HIGH,  fib,20);
        auto f30=pool.submit("fib(30)",Priority::LOW,   fib,30);
        auto f40=pool.submit("fib(40)",Priority::CRITICAL,fib,40);
        std::cout<<"  fib(10)="<<f10.get()<<" fib(20)="<<f20.get()<<" fib(30)="<<f30.get()<<" fib(40)="<<f40.get()<<"\n";
        auto bad=pool.submit("bad",Priority::NORMAL,[]()->int{ throw std::runtime_error("oops"); return 0; });
        try{ bad.get(); }catch(const std::exception& e){ std::cout<<"  exception caught: \""<<e.what()<<"\"\n"; }
        pool.shutdown();
        ok("Futures + exception propagation works");
    }

    // ── Test 3: Stress / throughput ───────────────────────────────────────
    banner("TEST 3 — Stress Test (throughput)");
    {
        constexpr int N=20000;
        size_t hw=std::max(1u,std::thread::hardware_concurrency());
        ThreadPool pool(hw);
        std::atomic<uint64_t> sum{0};
        auto t0=std::chrono::steady_clock::now();
        for(int i=0;i<N;++i)
            pool.enqueue("t"+std::to_string(i),static_cast<Priority>(i%4),[&sum,i]{ sum.fetch_add(i,std::memory_order_relaxed); });
        pool.wait_all();
        double el=std::chrono::duration<double>(std::chrono::steady_clock::now()-t0).count();
        uint64_t exp=(uint64_t)N*(N-1)/2;
        assert(sum.load()==exp);
        std::cout<<"  "<<N<<" tasks in "<<std::fixed<<std::setprecision(3)<<el<<"s  => "<<(int)(N/el)<<" tasks/sec\n";
        ok("All tasks ran, sum verified");
        pool.shutdown();
    }

    // ── Test 4: Lock-free MPMC queue ──────────────────────────────────────
    banner("TEST 4 — Lock-Free MPMC Queue (no mutex!)");
    {
        constexpr int P=4, C=4, PER=2000, TOT=P*PER;
        LockFreeQueue<int,1<<14> q;
        std::atomic<int> recv{0}; std::atomic<uint64_t> sum{0};
        auto t0=std::chrono::steady_clock::now();
        std::vector<std::thread> prods,cons;
        for(int p=0;p<P;++p) prods.emplace_back([&,p]{ for(int i=0;i<PER;++i){ int v=p*PER+i; while(!q.try_push(v)) std::this_thread::yield(); } });
        for(int c=0;c<C;++c) cons.emplace_back([&]{ while(recv.load()<TOT){ auto v=q.try_pop(); if(v){ sum.fetch_add(*v,std::memory_order_relaxed); recv.fetch_add(1,std::memory_order_release); } else std::this_thread::yield(); } });
        for(auto&t:prods)t.join(); for(auto&t:cons)t.join();
        double el=std::chrono::duration<double>(std::chrono::steady_clock::now()-t0).count();
        assert(sum.load()==(uint64_t)TOT*(TOT-1)/2);
        std::cout<<"  "<<TOT<<" items, 4 producers + 4 consumers, "<<std::fixed<<std::setprecision(3)<<el<<"s, "<<(int)(TOT/el)<<" ops/sec\n";
        ok("Lock-free MPMC: all items transferred, sum verified");
    }

    // ── Test 5: CPU affinity ───────────────────────────────────────────────
    banner("TEST 5 — CPU Affinity");
    {
        size_t hw=std::max(1u,std::thread::hardware_concurrency());
        ThreadPool pool(hw,true);
        std::atomic<int> done{0};
        for(size_t i=0;i<hw*4;++i)
            pool.enqueue("aff-"+std::to_string(i),Priority::NORMAL,[&done]{ volatile long x=0; for(int k=0;k<50000;++k)x+=k; done.fetch_add(1); });
        pool.wait_all(); pool.shutdown();
        ok("Affinized pool completed "+std::to_string(done.load())+" tasks");
    }

    // ── Test 6: Graceful shutdown ──────────────────────────────────────────
    banner("TEST 6 — Graceful Shutdown");
    {
        ThreadPool pool(4); std::atomic<int> done{0};
        for(int i=0;i<100;++i)
            pool.enqueue("s"+std::to_string(i),Priority::NORMAL,[&done]{ std::this_thread::sleep_for(1ms); done.fetch_add(1); });
        pool.shutdown();
        assert(done.load()==100);
        ok("All 100 tasks completed during shutdown (no task dropped)");
    }

    // ── Test 7: Metrics ────────────────────────────────────────────────────
    banner("TEST 7 — Metrics Collection");
    {
        ThreadPool pool(4);
        std::mt19937 rng(42); std::uniform_int_distribution<int> d(1,8);
        for(int i=0;i<15;++i){
            int ms=d(rng); Priority p=static_cast<Priority>(i%4);
            pool.enqueue("metrics-"+std::to_string(i),p,[ms]{ std::this_thread::sleep_for(std::chrono::milliseconds(ms)); });
        }
        pool.wait_all(); pool.shutdown();
        std::cout<<pool.metrics().report();
        std::cout<<pool.metrics().task_log(15);
        ok("Metrics collected");
    }

    std::cout<<"\n══════════════════════════════════════════════\n"
             <<"  ALL 7 TESTS PASSED — Scheduler works!\n"
             <<"══════════════════════════════════════════════\n";
    return 0;
}
