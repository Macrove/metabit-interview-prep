#include <cassert>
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


void test_all_in_seq(){
    std::vector<uint32_t> emits;
    std::vector<uint32_t> gaps;
    auto sequencer = FeedSequencer(1, 
                  [&](const Payload& pl){emits.push_back(pl.rpt_seq);},
                  [&](uint32_t expectation){gaps.push_back(expectation);}
                  );
    auto send = [&](uint32_t seq, PacketAction expectation){assert(sequencer.on_packet(seq, seq) == expectation);};
    send(1, PacketAction::PROCESSED_SINGLE_PACKET);
    send(2, PacketAction::PROCESSED_SINGLE_PACKET);
    send(3, PacketAction::PROCESSED_SINGLE_PACKET);
    send(4, PacketAction::PROCESSED_SINGLE_PACKET);
    assert(emits == std::vector<uint32_t>({1,2,3,4}));
    assert(gaps == std::vector<uint32_t>({}));
    std::cout << __func__ << " : PASS\n";
}
void test_duplicate(){
    std::vector<uint32_t> emits;
    std::vector<uint32_t> gaps;
    auto sequencer = FeedSequencer(1, 
                  [&](const Payload& pl){emits.push_back(pl.rpt_seq);},
                  [&](uint32_t expectation){gaps.push_back(expectation);}
                  );
    auto send = [&](uint32_t seq, PacketAction expectation){assert(sequencer.on_packet(seq, seq) == expectation);};
    send(1, PacketAction::PROCESSED_SINGLE_PACKET);
    send(2, PacketAction::PROCESSED_SINGLE_PACKET);
    send(2, PacketAction::IGNORE);
    send(3, PacketAction::PROCESSED_SINGLE_PACKET);
    assert(emits == std::vector<uint32_t>({1,2,3}));
    assert(gaps == std::vector<uint32_t>({}));
    std::cout << __func__ << " : PASS\n";
}
void test_1out_of_seq(){
    std::vector<uint32_t> emits;
    std::vector<uint32_t> gaps;
    auto sequencer = FeedSequencer(1, 
                  [&](const Payload& pl){emits.push_back(pl.rpt_seq);},
                  [&](uint32_t expectation){gaps.push_back(expectation);}
                  );
    auto send = [&](uint32_t seq, PacketAction expectation){assert(sequencer.on_packet(seq, seq) == expectation);};
    send(1, PacketAction::PROCESSED_SINGLE_PACKET);
    send(3, PacketAction::BUFFERED);
    send(2, PacketAction::REPLAY_COMPLETE);
    assert(emits == std::vector<uint32_t>({1,2,3}));
    assert(gaps == std::vector<uint32_t>({}));
    std::cout << __func__ << " : PASS\n";
}
void test_2out_of_seq(){
    std::vector<uint32_t> emits;
    std::vector<uint32_t> gaps;
    auto sequencer = FeedSequencer(1, 
                  [&](const Payload& pl){emits.push_back(pl.rpt_seq);},
                  [&](uint32_t expectation){gaps.push_back(expectation);}
                  );
    auto send = [&](uint32_t seq, PacketAction expectation){assert(sequencer.on_packet(seq, seq) == expectation);};
    send(1, PacketAction::PROCESSED_SINGLE_PACKET);
    send(4, PacketAction::BUFFERED);
    send(3, PacketAction::BUFFERED);
    send(2, PacketAction::REPLAY_COMPLETE);
    assert(emits == std::vector<uint32_t>({1,2,3,4}));
    assert(gaps == std::vector<uint32_t>({}));
    std::cout << __func__ << " : PASS\n";
}
void test_3out_of_seq(){
    std::vector<uint32_t> emits;
    std::vector<uint32_t> gaps;
    auto sequencer = FeedSequencer(1, 
                  [&](const Payload& pl){emits.push_back(pl.rpt_seq);},
                  [&](uint32_t expectation){gaps.push_back(expectation);}
                  );
    auto send = [&](uint32_t seq, PacketAction expectation){assert(sequencer.on_packet(seq, seq) == expectation);};
    send(1, PacketAction::PROCESSED_SINGLE_PACKET);
    send(5, PacketAction::BUFFERED);
    send(4, PacketAction::BUFFERED);
    send(3, PacketAction::GAP_DETECTED);
    assert(emits == std::vector<uint32_t>({1}));
    assert(gaps == std::vector<uint32_t>({2}));
    assert(sequencer.gap_resolved(3) == PacketAction::REPLAY_COMPLETE);
    assert(emits == std::vector<uint32_t>({1,4,5}));
    assert(gaps == std::vector<uint32_t>({2}));
    std::cout << __func__ << " : PASS\n";
}
void test_buf_in_replay(){
    std::vector<uint32_t> emits;
    std::vector<uint32_t> gaps;
    auto sequencer = FeedSequencer(1, 
                  [&](const Payload& pl){emits.push_back(pl.rpt_seq);},
                  [&](uint32_t expectation){gaps.push_back(expectation);}
                  );
    auto send = [&](uint32_t seq, PacketAction expectation){assert(sequencer.on_packet(seq, seq) == expectation);};
    send(1, PacketAction::PROCESSED_SINGLE_PACKET);
    send(4, PacketAction::BUFFERED);
    send(6, PacketAction::BUFFERED);
    send(2, PacketAction::REPLAY_COMPLETE);
    send(3, PacketAction::REPLAY_COMPLETE);
    send(5, PacketAction::REPLAY_COMPLETE);
    assert(emits == std::vector<uint32_t>({1,2,3,4,5,6}));
    assert(gaps == std::vector<uint32_t>({}));
    std::cout << __func__ << " : PASS\n";
}
void test_gap_in_replay(){
    std::vector<uint32_t> emits;
    std::vector<uint32_t> gaps;
    auto sequencer = FeedSequencer(1, 
                  [&](const Payload& pl){emits.push_back(pl.rpt_seq);},
                  [&](uint32_t expectation){gaps.push_back(expectation);}
                  );
    auto send = [&](uint32_t seq, PacketAction expectation){assert(sequencer.on_packet(seq, seq) == expectation);};
    send(1, PacketAction::PROCESSED_SINGLE_PACKET);
    send(4, PacketAction::BUFFERED);
    send(7, PacketAction::BUFFERED);
    send(2, PacketAction::REPLAY_COMPLETE);
    send(3, PacketAction::REPLAY_COMPLETE);
    send(6, PacketAction::BUFFERED);
    send(8, PacketAction::GAP_DETECTED);
    assert(emits == std::vector<uint32_t>({1,2,3,4}));
    assert(gaps == std::vector<uint32_t>({5}));
    sequencer.gap_resolved(7);
    assert(emits == std::vector<uint32_t>({1,2,3,4,8}));
    assert(gaps == std::vector<uint32_t>({5}));
    std::cout << __func__ << " : PASS\n";
}

int main(){
    test_all_in_seq();
    test_duplicate();
    test_1out_of_seq();
    test_2out_of_seq();
    test_3out_of_seq();
    test_buf_in_replay();
    test_gap_in_replay();
}
