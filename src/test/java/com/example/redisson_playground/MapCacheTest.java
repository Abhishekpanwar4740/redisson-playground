package com.example.redisson_playground;

import com.example.redisson_playground.dto.Student;
import org.junit.jupiter.api.Test;
import org.redisson.api.RMapCacheReactive;
import org.redisson.api.RMapReactive;
import org.redisson.codec.TypedJsonJacksonCodec;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.util.Arrays;
import java.util.Map;
import java.util.concurrent.TimeUnit;

public class MapCacheTest extends BaseTest{
    @Test
    public void MapCache(){
        RMapCacheReactive<String, Student> usersCache=this.client.getMapCache("user:cache", new TypedJsonJacksonCodec(String.class, Student.class));
        Student student1=new Student("Abhishek","Chandigarh",25, Arrays.asList(90,85,88));
        Student student2=new Student("John","New York",22,Arrays.asList(90,85,88));
        Student student3=new Student("Alice","Los Angeles",23,Arrays.asList(90,85,88));

        Mono<Void> st1=usersCache.put("st1",student1,5,TimeUnit.SECONDS).then();
        Mono<Void> st2=usersCache.put("st2",student2,10,TimeUnit.SECONDS).then();
        Mono<Void> st3=usersCache.put("st3",student3,20,TimeUnit.SECONDS).then();


        StepVerifier.create(st1.then(st2).then(st3).then()).verifyComplete();
        sleep(3000);
        usersCache.get("st1")
                .doOnNext(System.out::println)
                .subscribe();
        usersCache.get("st2")
                .doOnNext(System.out::println)
                .subscribe();
        sleep(3000);
        usersCache.get("st1")
                .doOnNext(System.out::println)
                .subscribe();
        usersCache.get("st2")
                .doOnNext(System.out::println)
                .subscribe();
    }
}
