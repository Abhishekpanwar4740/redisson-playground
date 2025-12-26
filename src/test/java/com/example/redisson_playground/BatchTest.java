package com.example.redisson_playground;

import org.junit.jupiter.api.Test;
import org.redisson.api.BatchOptions;
import org.redisson.api.RBatchReactive;
import org.redisson.api.RListReactive;
import org.redisson.api.RSetReactive;
import org.redisson.client.codec.LongCodec;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

public class BatchTest extends BaseTest {
    @Test
    public void batchTest() {
        RBatchReactive batch = this.client.createBatch(BatchOptions.defaults());
        RListReactive<Long> list = batch.getList("numbers", LongCodec.INSTANCE);
        RSetReactive<Long> set = batch.getSet("numbers-set", LongCodec.INSTANCE);
        for (long i = 1; i <= 20000; i++) {
            list.add(i);
            set.add(i);
        }
        StepVerifier.create(batch.execute().then())
                .verifyComplete();
    }
    @Test
    public void normalTest() {
        //RBatchReactive batch = this.client.createBatch(BatchOptions.defaults());
        RListReactive<Long> list = this.client.getList("numbers", LongCodec.INSTANCE);
        RSetReactive<Long> set = this.client.getSet("numbers-set", LongCodec.INSTANCE);
        Mono<Void> numbers=Flux.range(1,20000)
                .map(i->(long)i)
                .flatMap(i->list.add(i).then(set.add(i)))
                .then();
        StepVerifier.create(numbers)
                .verifyComplete();
    }
}
