package cloud.cholewa.amx.rabbit;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

//the account of the device events (HAS-537 grouped the vhost and the user, Sonar S107): its password is never printed
class DeviceEventConnectionAccountTest {

    @Test
    void should_never_print_the_password() {
        final DeviceEventConnection.Account account = new DeviceEventConnection.Account("/device", "device", "secret");

        assertThat(account.toString())
            .contains("/device", "device")
            .doesNotContain("secret");
    }
}
