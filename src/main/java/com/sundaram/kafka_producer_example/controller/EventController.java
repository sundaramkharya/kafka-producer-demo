package com.sundaram.kafka_producer_example.controller;

import com.sundaram.kafka_producer_example.dto.Customer;
import com.sundaram.kafka_producer_example.service.KafkaMessagePublisher;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/producer-app")
public class EventController {
    @Autowired
    private KafkaMessagePublisher kfp;
    @GetMapping("/publish/{message}")
    public ResponseEntity<?> publishMessage(@PathVariable String message){
        try{
            for(int i=0; i<=10000;i++){
                kfp.sendMessage(message+" : "+i);
            }

            return ResponseEntity.ok("message Published");
        }
        catch (Exception ex){
            return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR).build();
        }

    }
    @PostMapping("/publish")
    public void sendEvents(@RequestBody Customer customer){
       kfp.sendEventToTopic(customer);
    }
}
