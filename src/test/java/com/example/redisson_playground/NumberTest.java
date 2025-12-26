package com.example.redisson_playground;

import org.junit.jupiter.api.Test;
import org.redisson.api.RAtomicLong;
import org.redisson.api.RAtomicLongReactive;
import org.redisson.api.RBucketReactive;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.time.Duration;

public class NumberTest extends BaseTest{
    @Test
    public void keyValueIncreaseTest(){
        //set k v-- incr,decr
        RAtomicLongReactive atomicLong= this.client.getAtomicLong("user:2:visits");
        Mono<Void> mono=Flux.range(1,10)
                .delayElements(Duration.ofSeconds(1))
                .flatMap(i->atomicLong.incrementAndGet())
                .then();
        StepVerifier.create(mono).verifyComplete();
    }
}
