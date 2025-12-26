package com.example.redisson_playground;

import com.example.redisson_playground.dto.Student;
import org.junit.jupiter.api.Test;
import org.redisson.api.RBucketReactive;
import org.redisson.codec.JsonJacksonCodec;
import org.redisson.codec.TypedJsonJacksonCodec;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.util.Arrays;

public class KeyValueObjectTest extends BaseTest{
    @Test
    public void keyValueObjectTest() {
        Student student=new Student("John","New York",20, Arrays.asList(85,90,78));
        RBucketReactive<Student> bucket=this.client.getBucket("student:1",new TypedJsonJacksonCodec(Student.class));
        Mono<Void> set=bucket.set(student);
        Mono<Void> get=bucket.get()
                .doOnNext(System.out::println)
                .then();
        StepVerifier.create(set.concatWith(get)).verifyComplete();
    }
}
