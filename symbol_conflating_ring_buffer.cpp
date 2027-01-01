//Symbol-Conflating Ring Buffer / Dispatcher: Build a bounded queue between a fast feed thread and a slow consumer thread where pending updates for the same symbol_id overwrite the previous unconsumed update in-place instead of piling up in the queue.
//
//
//
//try_push({sym=1, bid=100, ask=101, seq=1}) -> true
//try_push({sym=2, bid=500, ask=502, seq=2}) -> true
//try_push({sym=1, bid=102, ask=103, seq=3}) -> true (replaces sym=1's unconsumed seq=1)
//try_push({sym=1, bid=104, ask=105, seq=4}) -> true (replaces sym=1's unconsumed seq=3)
//
//Now the consumer wakes up and drains the dispatcher:
//try_pop() -> {sym=1, bid=104, ask=105, seq=4}
//try_pop() -> {sym=2, bid=500, ask=502, seq=2}
//try_pop() -> std::nullopt (empty)


// state: buffer(fixed slot for a symbol), mutex to protect concurrent read/writes, 
// state: buffer<Slot> Slot{std::atomic<int> valid, QuoteUpdate}
// if valid is even, means read quote, after reading also if it's same as before => no torn read
// if valid if odd, means it's writing, so return.
//
// buffer has QuoteUpdate only if pending update, else null => QuoteUpdate constructed => buffer update, else nullopt
// mutex is locked if producer or consumer is accessing buffer => during read or write, mutex = locked. 

#include <array>
#include <atomic>
#include <cstdint>
#include <iostream>
#include <mutex>
#include <optional>
#include <thread>

struct QuoteUpdate {
  uint32_t symbol_id;
  int64_t bid;
  int64_t ask;
  uint64_t seq_num;
};

struct Slot{
    std::atomic<bool> lock{false};
    QuoteUpdate quote{};
};

template<uint32_t SymbolCount=32>
class SymbolConflatingRingBuffer{
public:
    bool try_push(const QuoteUpdate quote_upd){
        std::scoped_lock<std::mutex> lock(mtx);
        buf[quote_upd.symbol_id] = quote_upd;
        return true;
    }
    std::optional<QuoteUpdate> try_pop(){
        std::scoped_lock<std::mutex> lock(mtx);
        for(auto& upd:buf){
            if(!upd.has_value()) continue;
            auto res = upd;
            upd = std::nullopt;
            return res;
        }
        return std::nullopt;
    }
private:   
    std::array<std::optional<QuoteUpdate>, SymbolCount> buf;
    std::mutex mtx;
};

template<uint32_t SymbolCount=32>
class LockFreeSymbolConflatingRingBuffer{
public:
    bool try_push(const QuoteUpdate& quote_upd){
        auto& slot = buf[quote_upd.symbol_id];

        slot.lock.store(true, std::memory_order_release);
        slot.quote = quote_upd;
        slot.lock.store(true, std::memory_order_release);
        return true;
    }
    std::optional<QuoteUpdate> try_pop(){
        for(auto& upd:buf){
            if(upd.lock.load(std::memory_order_acquire) == false) continue;
            upd.lock.store(false, std::memory_order_release);

            auto res = upd.quote;
            if(upd.lock.load(std::memory_order_acquire) != false) continue;
            return std::optional(res);
        }
        return std::nullopt;
    }
private:   
    std::array<Slot, SymbolCount> buf;
};

void producer_(LockFreeSymbolConflatingRingBuffer<>& scrb){
    scrb.try_push({1,100,101,1});
    scrb.try_push({2,500,502,2});
    scrb.try_push({1,102,103,3});
    scrb.try_push({1,104,105,4});
}

void print(const std::optional<QuoteUpdate>& quote_upd){
    if(!quote_upd.has_value()){
        std::cout << "null\n";
        return;
    }
    std::cout << quote_upd->symbol_id << " " << quote_upd->bid << " " << quote_upd->ask <<  " " << quote_upd->seq_num << '\n';
}
void consumer_(LockFreeSymbolConflatingRingBuffer<>& scrb){
    print(scrb.try_pop());
    print(scrb.try_pop());
    print(scrb.try_pop());
}

int main(){
    //SymbolConflatingRingBuffer scrb;
    //auto producer = std::thread(producer_, std::ref(scrb));
    //auto consumer = std::thread(consumer_, std::ref(scrb));
    //producer.join();
    //consumer.join();

    LockFreeSymbolConflatingRingBuffer scrb2;
    auto producer2 = std::thread(producer_, std::ref(scrb2));
    auto consumer2 = std::thread(consumer_, std::ref(scrb2));
    producer2.join();
    consumer2.join();
}
