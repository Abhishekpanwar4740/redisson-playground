package com.example.redisson_playground;

import com.example.redisson_playground.dto.Student;
import org.junit.jupiter.api.Test;
import org.redisson.api.RMapReactive;
import org.redisson.client.codec.StringCodec;
import org.redisson.codec.JsonJacksonCodec;
import org.redisson.codec.TypedJsonJacksonCodec;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.util.Arrays;
import java.util.Map;

public class MapTest extends BaseTest{
    @Test
    public void mapTest(){
        RMapReactive<String,String> map=this.client.getMap("user:1", StringCodec.INSTANCE);
       Map<String,String> map1= Map.of(
                "name","Panwar",
                "email","abhishek@gmail.com",
                "phone","1234567890"
        );
        Mono<String> name=map.put("name","Abhishek");
        Mono<String> email=map.put("email","abhishek@gmail.com");
        Mono<String> phone=map.put("phone","1234567890");
        StepVerifier.create(name.concatWith(email).concatWith(phone).then()).verifyComplete();
        sleep(10000);
        StepVerifier.create(map.putAll(map1).then()).verifyComplete();

    }
    @Test
    public void mapTest2(){
        RMapReactive<String, Student> users=this.client.getMap("user:1", new TypedJsonJacksonCodec(String.class, Student.class));
        Student student1=new Student("Abhishek","Chandigarh",25, Arrays.asList(90,85,88));
        Student student2=new Student("John","New York",22,Arrays.asList(90,85,88));
        Student student3=new Student("Alice","Los Angeles",23,Arrays.asList(90,85,88));
        Map<String,Student> map1= Map.of(
                "st1",student1,
                "st2",student2,
                "st3",student3
        );

        StepVerifier.create(users.putAll(map1).then()).verifyComplete();
    }
}
