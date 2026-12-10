// Multi-Feed Deterministic Merger: Merge K feeds emitting 
// NOTE:(exchange_timestamp, venue_id, seq_num, quote) using a 
//
// std::priority_queue (min-heap). 
// Enforce deterministic tie-breaking (timestamp -> venue_id -> seq_num) and 
// handle clock skew / late packets arriving behind the current emitted 
// watermark.
//
// venue 1 delay = 2, venue 2 delay = 3, venue 3 delay = 2. max allowed = 3. 
// t=1 [] 
// t=2 []
// t=3 [{1,1,1,Q}] => wait
// t=4 [{1,1,1,Q}, {1,2,1,Q},{2,1,2,Q}] => 4-3=1=>[{1,1,1,Q}, {1,2,1,Q}], max processed ts=1
// t=5 [{2,1,2,Q},{3,1,3,Q},{1,3,1,Q},{3,2,3,Q}] => 5-3=2=>[{2,1,2,Q}], max processed ts=2. ignored ts=1. ignored venue = 2,ts=3
// t=6 [{3,1,3,Q},{3,2,3,Q}] => empty buffer if any is pending
//
// watermark = local - max allowed threshold, allow all with timestamp < watermark, and drop all packets with time less than max processed timestamp
//
// venue 1 - [{...},{...}]
// ...
// venue K - [{...},{...}]
// in each event loop, buffer for venue [1,K] refreshes
// we compute watermark, we loop over each buffer, and pop for each packet with time < watermark. but ignore all with ts < max processed ts
// put the accepted ones in pq. 
// while loop over pq until empty, in each iter, pop one, and advance max processed ts.
//
// NOTE:pq, pq.size() (internal), max_processed_ts, local_ts for watermark(internal), const max_delay , venue_queue_pointers[]
//
// every packet with ts such that: max_processed_ts<ts<=watermark, is processed in order(ts,venueid,seqnum)
//

#include <chrono>
#include <iostream>
#include <queue>
struct Quote{
    double price{0.0};
    uint32_t qty{0};
};
struct Packet{
    uint64_t exchange_timestamp{0};  
    uint16_t venue_id{0};
    uint64_t seq_num{0};
    Quote quote{};

};
struct Compare{
    bool operator() (const Packet& a, const Packet& b) const {
        if(a.exchange_timestamp > b.exchange_timestamp) return true;
        else if (a.exchange_timestamp < b.exchange_timestamp) return false;

        if(a.venue_id > b.venue_id) return true;
        else if(a.venue_id < b.venue_id) return false;

        if(a.seq_num > b.seq_num) return true;
        return false;
    }
}; 
template<typename Emit_Fn>
class MultiFeedDeterministicMerger{
public:
    MultiFeedDeterministicMerger(Emit_Fn emit_) : emit(emit_) {}

    void ingest_packets(){
        using namespace std::chrono;
        //uint64_t watermark = high_resolution_clock::now().time_since_epoch().count();
        
        uint64_t watermark = ++local < max_delay ? 0 : local - max_delay;
        for(auto& venue:*venue_queue_pointers){
            while(!venue.empty()){
                uint64_t packet_ts = venue.front().exchange_timestamp;
                if(packet_ts <= watermark){
                    if(packet_ts < max_processed_ts){
                        venue.pop();
                    }
                    else{
                        pq.push(venue.front());
                        venue.pop();
                    }
                }
                else break; // assumption : all exchange feeds are time sorted
            }
        }
        while(!pq.empty()){
            max_processed_ts = pq.top().exchange_timestamp;
            emit(pq.top());
            pq.pop();
        }
    }

    void reset_feeds(std::vector<std::queue<Packet>>& feeds, uint32_t max_delay_){
        venue_queue_pointers = &feeds;
        max_delay = max_delay_;
    }
private:
    uint64_t local{0};
    std::vector<std::queue<Packet>>* venue_queue_pointers;
    std::priority_queue<Packet, std::vector<Packet>, Compare> pq;
    uint64_t max_processed_ts{0};
    uint32_t max_delay{0};
    Emit_Fn emit;
};

void emit(const Packet& pk){
    std::cout << "{" << pk.exchange_timestamp << "," << pk.venue_id << "," << 
    pk.seq_num << ",(" << pk.quote.price << "," << pk.quote.qty << ")}" << ",";
}

template<typename MFDM>
void run_test1(MFDM& feed_merger){
    std::vector<std::queue<Packet>> feeds(3);
    feed_merger.reset_feeds(feeds,3);
    feed_merger.ingest_packets();
    std::cout << '\n';
    feed_merger.ingest_packets();
    std::cout << '\n';
    feeds[0].push({1,1,1,{}});
    feed_merger.ingest_packets();
    std::cout << '\n';
    feeds[1].push({1,2,1,{}});
    feeds[0].push({2,1,2,{}});
    feed_merger.ingest_packets();
    std::cout << '\n';
    feeds[0].push({3,1,3,{}});
    feeds[2].push({1,3,1,{}});
    feeds[1].push({3,2,3,{}});
    feed_merger.ingest_packets();
    std::cout << '\n';
    feed_merger.ingest_packets();
    std::cout << '\n';
}

int main(){
    MultiFeedDeterministicMerger M([](const Packet& pk){emit(pk);});
    run_test1(M);
}
