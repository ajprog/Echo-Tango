// g++ -std=c++11 -O2 -pthread tests/pcm_pipe_test.cpp -o /tmp/pcm-test && /tmp/pcm-test
#include "../src/pcm_pipe.h"
#include <cassert>
#include <thread>
#include <vector>
#include <cstdio>
using Q=PcmPipe<512>;
static void put(Q &q, uint32_t first, unsigned count=512) {
    auto *b=q.reserve(); assert(b);
    b->stamp={first,(first+count)/8,64,64,0,0,count,false};
    for(unsigned i=0;i<count;++i)b->data[i]=int16_t(first+i);
    q.publish();
}
int main(){
    Q q;
    std::vector<Q::Block> mem(512);
    assert(!q.init(mem.data(),3));
    assert(q.init(mem.data(),512,UINT32_MAX-17));
    Q::Stamp s;
    int16_t data[512];
    // Stall the writer 16.576 s at 8 kHz. Drain in order, even over index wrap.
    for(unsigned i=0;i<259;++i)put(q,i*512);
    for(unsigned i=0;i<259;++i){
        assert(q.pop(s,data) && s.first==i*512);
        for(unsigned j=0;j<512;++j)assert(data[j]==int16_t(i*512+j));
    }
    assert(!q.pop(s,data));
    for(unsigned i=0;i<512;++i)put(q,i*512);
    assert(!q.reserve());
    for(unsigned i=0;i<512;++i)assert(q.pop(s,data) && s.first==i*512);
    // One rejected full block. Check the gap and the next partial block.
    uint32_t next=s.first+s.count;
    put(q,next+512,31);
    assert(q.pop(s,data) && s.first-next==512 && s.count==31);
    put(q,32);q.discard();assert(!q.pop(s,data));
    // Concurrent publication with sample wrap and repeated 30 s boundaries.
    uint32_t start=UINT32_MAX-2047;
    std::thread producer([&](){
        for(unsigned i=0;i<20000;++i){
            while(!q.reserve()) std::this_thread::yield();
            put(q,start+i*512);
        }
    });
    unsigned stored=24000,clips=0;
    for(unsigned i=0;i<20000;++i){
        while(!q.pop(s,data))std::this_thread::yield();
        assert(s.first==start+i*512);
        for(unsigned j=0;j<512;++j)assert(data[j]==int16_t(s.first+j));
        size_t n=Q::prefix(stored,240000,s.count);
        stored+=n;
        if(stored==240000){ ++clips;stored=24000+s.count-n; }
        assert(clips*216000u+stored-24000u==(i+1)*512);
    }
    producer.join();
    assert(!q.depth());
    // Three-minute SD clip with three seconds of history. Stream through
    // a 2.048 second queue, including 1.6 seconds of simulated SD blocking.
    Q sd;
    assert(sd.init(mem.data(),32));
    const unsigned limit=8000u*180u;
    unsigned wav=24000,submitted=0,consumed=0;
    while(wav<limit){
        if(sd.depth()==0){
            for(unsigned j=0;j<25;++j){put(sd,submitted);submitted+=512;}
        }
        assert(sd.pop(s,data) && s.first==consumed);
        const auto take=Q::prefix(wav,limit,s.count);
        wav+=take;
        consumed+=take;
        if(wav==limit){
            assert(wav*2u+44u==2880044u);
            assert(consumed==1416000u);
            assert(consumed+sd.depth()*512u+(s.count-take)==submitted);
        }
    }
    assert(Q::prefix(0,0,512)==0);
    assert(Q::prefix(240010,240000,512)==0);
    // Buffered input must not expire on writer wall time. Empty dead input must.
    assert(Q::elapsed(2000,31000,40000,true)==29000);
    assert(Q::elapsed(2000,31000,40000,false)==38000);
    assert(Q::elapsed(UINT32_MAX-7,4,100,true)==12);
    puts("PASS: stall, overflow, partial blocks, wrap, 10240000 concurrent samples, split accounting, 180s SD clip, deadlines");
}
