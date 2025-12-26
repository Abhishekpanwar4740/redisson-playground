package com.example.redisson_playground;

import org.junit.jupiter.api.Test;
import org.redisson.api.DeletedObjectListener;
import org.redisson.api.ExpiredObjectListener;
import org.redisson.api.RBucketReactive;
import org.redisson.client.codec.StringCodec;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.util.concurrent.TimeUnit;

public class EventListenerTest extends BaseTest{
    @Test
    public void expireEventListenerTest(){
        String key="user:4:name";
        String value="Abhishek4";

        // Set value
        RBucketReactive<String> bucket=this.client.getBucket(key, StringCodec.INSTANCE);
        Mono<Void> set=bucket.set(value,10, TimeUnit.SECONDS);
        Mono<Void> get=bucket.get()
                .doOnNext(System.out::println)
                .then();
        Mono<Void> event=bucket.addListener(new ExpiredObjectListener() {
            @Override
            public void onExpired(String s) {
                System.out.println("Key expired: "+s);
            }
        }).then();
        StepVerifier.create(set.concatWith(get).concatWith(event))
                .verifyComplete();

          sleep(11000);
//        Mono<Boolean> mono=bucket.expire(60,TimeUnit.SECONDS);
//        StepVerifier.create(mono)
//                .expectNext(true)
//                .verifyComplete();
//        Mono<Void> ttl=bucket.remainTimeToLive()
//                .doOnNext(System.out::println)
//                .then();
//        StepVerifier.create(ttl)
//                .verifyComplete();
    }
    @Test
    public void deletedEventListenerTest(){
        String key="user:4:name";
        String value="Abhishek4";

        // Set value
        RBucketReactive<String> bucket=this.client.getBucket(key, StringCodec.INSTANCE);
        Mono<Void> set=bucket.set(value);
        Mono<Void> get=bucket.get()
                .doOnNext(System.out::println)
                .then();
        Mono<Void> event=bucket.addListener(new DeletedObjectListener() {
            @Override
            public void onDeleted(String s) {
                System.out.println("Key deleted: "+s);
            }
        }).then();
        StepVerifier.create(set.concatWith(get).concatWith(event))
                .verifyComplete();
        sleep(60000);

    }
}
