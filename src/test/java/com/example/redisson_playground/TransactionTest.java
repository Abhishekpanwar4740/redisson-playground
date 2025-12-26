package com.example.redisson_playground;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.redisson.api.RBucketReactive;
import org.redisson.api.RTransaction;
import org.redisson.api.RTransactionReactive;
import org.redisson.api.TransactionOptions;
import org.redisson.client.codec.LongCodec;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

public class TransactionTest extends BaseTest {
    private RBucketReactive<Long> user1Balance;
    private RBucketReactive<Long> user2Balance;

    @BeforeAll
    public void accountSetUp() {
        this.user1Balance = this.client.getBucket("user:1:balance", LongCodec.INSTANCE);
        this.user2Balance = this.client.getBucket("user:2:balance", LongCodec.INSTANCE);
        Mono<Void> setup = user1Balance.set(100L).then(user2Balance.set(200L)).then();
        StepVerifier.create(setup).verifyComplete();
    }

    @AfterAll
    public void accountBalanceStatus() {
        Mono<Void> balances = Flux.zip(this.user1Balance.get(), this.user2Balance.get())
                .doOnNext(System.out::println)
                .then();
        StepVerifier.create(balances)
                .verifyComplete();
    }
    @Test
    public void nonTransactionTest() {
        this.transfer(user1Balance, user2Balance, 50L)
                .thenReturn(0)
                .map(i -> (5 / i))
                .doOnError(System.out::println)
                .subscribe();
        sleep(1000);
    }

    @Test
    public void transactionTest() {
        RTransactionReactive transaction = this.client.createTransaction(TransactionOptions.defaults());

        RBucketReactive<Long> user1Balance = transaction.getBucket("user:1:balance", LongCodec.INSTANCE);
        RBucketReactive<Long> user2Balance = transaction.getBucket("user:2:balance", LongCodec.INSTANCE);
        this.transfer(user1Balance, user2Balance, 50L)
                .thenReturn(0)
//                .map(i -> (5 / i))
                .then(transaction.commit())
                .doOnError(System.out::println)
                .onErrorResume(ex -> transaction.rollback())
                .subscribe();
        sleep(1000);
    }

    public Mono<Void> transfer(RBucketReactive<Long> from, RBucketReactive<Long> to, long amount) {
        return Flux.zip(from.get(), to.get())
                .filter(t -> t.getT1() >= amount)
                .flatMap(t -> from.set(t.getT1() - amount).thenReturn(t))
                .flatMap(t -> to.set(t.getT2() + amount))
                .then();
    }
}
