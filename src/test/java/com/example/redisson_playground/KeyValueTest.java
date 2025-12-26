package com.example.redisson_playground;

import org.junit.jupiter.api.Test;
import org.redisson.api.RBucketReactive;
import org.redisson.client.codec.StringCodec;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.util.concurrent.TimeUnit;

public class KeyValueTest extends BaseTest {
    @Test
    public void testKeyValueOperations(){
        String key="user:3:name";
        String value="Abhishek3";

        // Set value
        RBucketReactive<String> bucket=this.client.getBucket(key, StringCodec.INSTANCE);
        Mono<Void> set=bucket.set(value);
        Mono<Void> get=bucket.get()
                .doOnNext(System.out::println)
                .then();
        StepVerifier.create(set.concatWith(get))
                .verifyComplete();
    }
    @Test
    public void expiryTest(){
        String key="user:3:name";
        String value="Abhishek3";

        // Set value
        RBucketReactive<String> bucket=this.client.getBucket(key, StringCodec.INSTANCE);
        Mono<Void> set=bucket.set(value,10, TimeUnit.MINUTES);
        Mono<Void> get=bucket.get()
                .doOnNext(System.out::println)
                .then();
        StepVerifier.create(set.concatWith(get))
                .verifyComplete();
    }
    @Test
    public void expiryExtendTest(){
        String key="user:4:name";
        String value="Abhishek4";

        // Set value
        RBucketReactive<String> bucket=this.client.getBucket(key, StringCodec.INSTANCE);
        Mono<Void> set=bucket.set(value,10, TimeUnit.SECONDS);
        Mono<Void> get=bucket.get()
                .doOnNext(System.out::println)
                .then();
        StepVerifier.create(set.concatWith(get))
                .verifyComplete();

        sleep(5000);
        Mono<Boolean> mono=bucket.expire(60,TimeUnit.SECONDS);
        StepVerifier.create(mono)
                .expectNext(true)
                .verifyComplete();
        Mono<Void> ttl=bucket.remainTimeToLive()
                .doOnNext(System.out::println)
                .then();
        StepVerifier.create(ttl)
                .verifyComplete();

    }
}
