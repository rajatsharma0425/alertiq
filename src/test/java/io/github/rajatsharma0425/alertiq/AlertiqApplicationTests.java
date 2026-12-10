package io.github.rajatsharma0425.alertiq;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;

@Import(TestcontainersConfiguration.class)
@SpringBootTest
class AlertiqApplicationTests {

	@Test
	void contextLoads() {
	}

}
