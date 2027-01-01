#include <iostream>
#include <map>
#include<vector>
#include<cstdint>
//Contiguous Stream Sequencer (Highest Priority): Write a class FeedSequencer with on_packet(uint64_t seq, Payload data) and a callback emit(Payload). Handle duplicates (seq < m_expectation), out-of-order buffering (seq > m_expectation), and a max buffer window / gap-skip policy (force_advance_to(seq)). Start with std::map<uint64_t, Payload>, then refactor to a fixed-size ring buffer.


struct Payload{
    Payload(uint64_t i): rpt_seq(i) {}
    uint64_t rpt_seq{0};
};

// processed packet is always in seq, if not-> notify user

enum class PacketAction{
    IGNORE,
    REPLAY_COMPLETE,
    BUFFERED,
    GAP_DETECTED,
    PROCESSED_SINGLE_PACKET
};
template<typename EmitCB, typename GapCB, uint32_t MAX_BUF_SIZE=2>
class FeedSequencer{
public:
    explicit FeedSequencer(EmitCB emit_, GapCB notify_gap_) 
    : emit(emit_) 
    , notify_gap(notify_gap_)
    {}

    explicit FeedSequencer(uint64_t expect, EmitCB emit_, GapCB notify_gap_)
    : m_expectation(expect)
    , emit(emit_)
    , notify_gap(notify_gap_)
    {}

    //example
    //ignore case: 1, 2, 2, 3, 4 -> process 1, process 2, ignore 2, process 3, process 4
    //gap handled by buffer case: 1,2,4,3,3 -> process 1, process 2, buffer 4, process 3 and replay buf(4 is processed), ignore 3
    //gap not handled by buffer cas: 1,2,4,5,6,7->process 1,process 2, buffer 4, buffer 5, size of buf > 2=>gap detected buffer 6, buffer 7

    //state
    // expectation | is_gap_mode | buf, buf.size | isReplayMode
    //
    //invariants: packets are always processed in sequence
    //
    //code:
    // on_packet:
    // seq < expectation => state = const, out = ignore
    // is_gap_mode => state = out = append_to_buffer() 
    // seq = expectation => process_packet(), startReplay(), out = processed packet and replayed buf, 
    // seq > expectation => out = append_to_buffer()
    //
    // append_to_buffer(): if(!isReplay) buf.try_emplace(key,val); if(buf.size > MAX) gapDetected(), return GAP_DETECTED; else return BUFFERED;
    // process_packet(): emit(data), ++expectation;
    // startReplay(): is_replay_mode = true, for(key,val:buf) if(GAP_DETECTED = on_packet(key,val)) stopReplay(); stopReplay();
    // stopReplay(): isReplay = false
    // gapDetected(): is_gap_mode = true; notify_gap();


    PacketAction on_packet(uint64_t seq, const Payload& data){
        std::cout << seq << " " << is_gap_mode << '\n';
        if(seq < m_expectation){
            return PacketAction::IGNORE;
        }

        if(is_gap_mode){
            return append_to_buffer(seq, data);
        }

        if(seq == m_expectation){
            process_packet(seq, data);
            if(!is_replay_mode && buf.size())
                return start_replay();
            return PacketAction::PROCESSED_SINGLE_PACKET;
        }
        //seq > m_expectation
        return append_to_buffer(seq, data);
    }
    // will set new expectation, start replay, if out of seq, and buf size > than max, then issue another gap notif, else not. 
    PacketAction gap_resolved(uint64_t last_seq_processed){
        m_expectation = last_seq_processed + 1;
        is_gap_mode = false;
        return start_replay();
    }
    // gap policy
    //void force_advance_to(uint64_t seq);
    // cb
private:
    PacketAction append_to_buffer(uint64_t seq, const Payload& data){
        if(!is_replay_mode){
            buf.try_emplace(seq, data);
        }
        if(buf.size() > MAX_BUF_SIZE){
            if(!is_gap_mode) start_gap_mode();
            return PacketAction::GAP_DETECTED;
        }
        return PacketAction::BUFFERED;
    }
    void process_packet(uint64_t seq, const Payload& data){
        emit(data);
        ++m_expectation;
    }
    PacketAction start_replay(){
        is_replay_mode = true;
        for(auto it = buf.begin(); it!=buf.end();){
            const auto&[seq, data] = *it;
            //std::cout << seq << " " << data.rpt_seq << '\n';
            auto status = on_packet(seq, data);
            if(status == PacketAction::BUFFERED){
                it++;
                continue;
            }
            if(PacketAction::GAP_DETECTED == status){
                stop_replay();
                return PacketAction::GAP_DETECTED;
            }
            it = buf.erase(it);
        }
        stop_replay();
        return PacketAction::REPLAY_COMPLETE;
    }

    void start_gap_mode(){
        is_gap_mode = true; 
        notify_gap(m_expectation);
    }
    void stop_replay(){
        is_replay_mode = false;
    }
    std::map<uint64_t, const Payload> buf;
    uint64_t m_expectation{1};
    bool is_replay_mode{false};
    bool is_gap_mode{false};
    EmitCB emit;
    GapCB notify_gap;
};

void emit(const Payload& data){
    //std::cout << "Process data: " << data.rpt_seq << '\n';
}
void notify_gap(uint64_t seq){
    std::cout << "Activate Snapshot routine, gap of 10 at seq: " << seq << '\n';
}

int main(){
    auto emit_lambda = [](const Payload& data){emit(data);};
    auto notify_gap_lambda = [](uint64_t seq){notify_gap(seq);};
    FeedSequencer sequencer(1, emit_lambda, notify_gap_lambda);
    std::vector<int> v = {1,2,4,6,3};
    std::vector<Payload> pl;
    for(auto i:v) pl.emplace_back(i);
    for(int i=0;i<v.size();++i){
        std::cout << v[i] << ' ';
        switch(sequencer.on_packet(v[i], pl[i])){
            case PacketAction::IGNORE:
                std::cout << "IGNORE ";
                break;
            case PacketAction::PROCESSED_SINGLE_PACKET:
                std::cout << "PROCESSED_SINGLE_PACKET ";
                break;
            case PacketAction::BUFFERED:
                std::cout << "BUFFERED ";
                break;
            case PacketAction::GAP_DETECTED:
                std::cout << "GAP_DETECTED ";
                break;
            case PacketAction::REPLAY_COMPLETE:
                std::cout << "REPLAY_COMPLETE ";
                break;
        }
        std::cout << '\n';
    }
    //std::cout << 4 << " ";
    //switch(sequencer.gap_resolved(4)){
    //    case PacketAction::IGNORE:
    //        std::cout << "IGNORE ";
    //        break;
    //    case PacketAction::PROCESSED_SINGLE_PACKET:
    //        std::cout << "PROCESSED_SINGLE_PACKET ";
    //        break;
    //    case PacketAction::BUFFERED:
    //        std::cout << "BUFFERED ";
    //        break;
    //    case PacketAction::GAP_DETECTED:
    //        std::cout << "GAP_DETECTED ";
    //        break;
    //    case PacketAction::REPLAY_COMPLETE:
    //        std::cout << "REPLAY_COMPLETE ";
    //        break;
    //}
    //    std::cout << '\n';

}
