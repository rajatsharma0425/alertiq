package io.github.rajatsharma0425.alertiq.ingestion;

import org.junit.jupiter.api.Test;
import static org.assertj.core.api.Assertions.assertThat;

class HashingTest {
     @Test
    void sha256HexMatchesTheKnownVectorForAbc() {
        assertThat(Hashing.sha256Hex("abc"))
                .isEqualTo("ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad");
    }

    @Test
    void lengthPrefixDistinguishesNullEmptyAndValue() {
        assertThat(Hashing.lengthPrefixed("hello")).isEqualTo("5:hello");
        assertThat(Hashing.lengthPrefixed("")).isEqualTo("0:");
        assertThat(Hashing.lengthPrefixed(null)).isEqualTo("-:");
    }
}
