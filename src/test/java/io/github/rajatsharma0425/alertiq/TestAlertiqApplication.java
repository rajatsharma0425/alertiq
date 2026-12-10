package io.github.rajatsharma0425.alertiq;

import org.springframework.boot.SpringApplication;

public class TestAlertiqApplication {

	public static void main(String[] args) {
		SpringApplication.from(AlertiqApplication::main).with(TestcontainersConfiguration.class).run(args);
	}

}
