package com.example.redisson_playground;

import org.junit.jupiter.api.Test;
import org.redisson.api.RScoredSortedSet;
import org.redisson.api.RScoredSortedSetReactive;
import org.redisson.client.codec.StringCodec;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.util.function.Function;

public class SortedSetTest  extends BaseTest{
    @Test
    public void sortedSetTest(){
        RScoredSortedSetReactive<String> sortedSet=this.client.getScoredSortedSet("students:scores", StringCodec.INSTANCE);
        Mono<Void> mono=sortedSet.addScore("sam",12.24)
                .then(sortedSet.add(23.34,"mike"))
                .then(sortedSet.addScore("jake",7))
                .then();
        StepVerifier.create(mono)
                .verifyComplete();
        sortedSet.entryRange(0,1)
                .flatMapIterable(Function.identity())
                .map(se->se.getScore()+se.getValue())
                .doOnNext(System.out::println)
                .subscribe();

        sleep(1000);
    }
}
