package com.example.redisson_playground;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.redisson.api.RBlockingDeque;
import org.redisson.api.RBlockingDequeReactive;
import org.redisson.client.codec.LongCodec;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.time.Duration;

public class MessageQueueTest extends BaseTest {
    private RBlockingDequeReactive<Long> msgQueue;
    @BeforeAll
    public void setupQueue(){
        this.msgQueue=this.client.getBlockingDeque("message-queue", LongCodec.INSTANCE);
    }
    @Test
    public void consumer1(){
        this.msgQueue.takeElements()
                .doOnNext(i-> System.out.println("Consumer 1 processed message: "+i))
                .doOnError(System.out::println)
                .subscribe();
        sleep(600000);
    }
    @Test
    public void consumer2(){
        this.msgQueue.takeElements()
                .doOnNext(i-> System.out.println("Consumer 2 processed message: "+i))
                .doOnError(System.out::println)
                .subscribe();
        sleep(600000);
    }
    @Test
    public void producer(){
        Mono<Void> mono=Flux.range(1,100)
                .delayElements(Duration.ofSeconds(1))
                .doOnNext(i-> System.out.println("Producing message: "+i))
                .flatMap(i->this.msgQueue.offer((long)i))
                .then();

        StepVerifier.create(mono)
                .verifyComplete();
    }

}
