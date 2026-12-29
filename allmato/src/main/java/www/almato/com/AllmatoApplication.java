package www.almato.com;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

@SpringBootApplication (
        scanBasePackages = {
        "www.almato.com",
        "com.allmato.common"
        }
)
public class AllmatoApplication {

    public static void main(String[] args) {
        SpringApplication.run(AllmatoApplication.class, args);
    }

}
