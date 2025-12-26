package com.example.redisson_playground;

import com.example.redisson_playground.config.RedissonConfig;
import com.example.redisson_playground.dto.Student;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.redisson.api.options.LocalCachedMapOptions;
import org.redisson.api.RLocalCachedMap;
import org.redisson.api.RedissonClient;
import org.redisson.codec.TypedJsonJacksonCodec;
import reactor.core.publisher.Flux;

import java.time.Duration;
import java.util.Arrays;

public class LocalCachedMapTest extends BaseTest {
    private RLocalCachedMap<Integer, Student> studentMap;

    @BeforeAll
    public void setUpClient() {
        RedissonConfig config = new RedissonConfig();
        RedissonClient redissonClient = config.getClient();
        ;
        LocalCachedMapOptions<Integer, Student> mapOptions = LocalCachedMapOptions.<Integer, Student>name("students")
                .codec(new TypedJsonJacksonCodec(Integer.class, Student.class))
                .syncStrategy(LocalCachedMapOptions.SyncStrategy.NONE)
                .reconnectionStrategy(LocalCachedMapOptions.ReconnectionStrategy.CLEAR);

        this.studentMap = redissonClient.getLocalCachedMap(mapOptions);

//        LocalCachedMapOptions<Integer,Student> mapOptions=LocalCachedMapOptions.<Integer,Student>defaults()
//                .syncStrategy(LocalCachedMapOptions.SyncStrategy.UPDATE)
//                        .reconnectionStrategy(LocalCachedMapOptions.ReconnectionStrategy.NONE);
//
//        this.studentMap=redissonClient.getLocalCachedMap("students",new TypedJsonJacksonCodec(Integer.class, Student.class),mapOptions);

    }

    @Test
    public void appServer1() {

        Student student1 = new Student("Alice", "Los Angeles", 22, Arrays.asList(1, 2, 3));
        Student student2 = new Student("Bob", "Chicago", 23, Arrays.asList(1, 2, 3));
        studentMap.put(1, student1);
        studentMap.put(2, student2);
        Flux.interval(Duration.ofSeconds(1))
                .doOnNext(i -> System.out.println(i + " ==> " + studentMap.get(1)))
                .subscribe();
        sleep(600000);

    }
    @Test
    public void appServer2() {

        Student student1 = new Student("Alice-updated3", "Los Angeles", 22, Arrays.asList(1, 2, 3));
        studentMap.put(1, student1);


    }
}
