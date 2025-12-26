package com.example.redisson_playground;

import org.junit.jupiter.api.Test;
import org.redisson.api.RDequeReactive;
import org.redisson.api.RListReactive;
import org.redisson.api.RQueueReactive;
import org.redisson.client.codec.LongCodec;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.LongStream;

public class ListQueueStackTest extends BaseTest {
    @Test
    public void listAddTest() {
        RListReactive<Long> list = this.client.getList("number-input", LongCodec.INSTANCE);
        List<Long> longList = LongStream.rangeClosed(1, 10)
                .boxed()
                .collect(Collectors.toList());
//        Mono<Void> listAdd = Flux.range(1, 10)
//                .map(Long::valueOf)
//                .flatMap(list::add)
//                .then();
        StepVerifier.create(list.addAll(longList).then())
                .verifyComplete();
        StepVerifier.create(list.size())
                .expectNext(80)
                .verifyComplete();
    }

    @Test
    public void fifoAddTest() {
        RQueueReactive<Long> queue = this.client.getQueue("number-input", LongCodec.INSTANCE);
        Mono<Void> queuePoll= queue.poll()
                .repeat(3)
                .doOnNext(System.out::println)
                .then();
//        Mono<Void> listAdd = Flux.range(1, 10)
//                .map(Long::valueOf)
//                .flatMap(list::add)
//                .then();
        StepVerifier.create(queuePoll)
                .verifyComplete();
        StepVerifier.create(queue.size())
                .expectNext(60)
                .verifyComplete();
    }

    @Test
    public void lifoAddTest() {
        RDequeReactive<Long> stack = this.client.getDeque("number-input", LongCodec.INSTANCE);
       Mono<Void> stackPoll= stack.pollLast()
                .repeat(3)
               .doOnNext(System.out::println)
                .then();
//        Mono<Void> listAdd = Flux.range(1, 10)
//                .map(Long::valueOf)
//                .flatMap(list::add)
//                .then();
        StepVerifier.create(stackPoll)
                .verifyComplete();
        StepVerifier.create(stack.size())
                .expectNext(52)
                .verifyComplete();
    }
}
