package io.github.mostavassoli.streamjack.sample.action;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

import io.github.mostavassoli.streamjack.sample.action.PostgresFollowUpStore.ActionData;
import org.junit.jupiter.api.Test;

class FollowUpFingerprintTest {

    @Test
    void prefixesEachFieldWithItsUtf8ByteLength() {
        // SHA-256 of 00 00 00 02 C3 A9 00 00 00 03 E9 9B AA.
        assertThat(ActionData.fromMessage("C-1", "é", "雪").sourceDigest())
                .isEqualTo("30eaf609b1e19ee25eb4b843b35d649f7f7f1e2a41b93e0279d6e8463b6c20f0");
    }

    @Test
    void doesNotCollapseDifferentPairsWithTheSameConcatenation() {
        assertThat(ActionData.fromMessage("C-1", "ab", "c").sourceDigest())
                .isNotEqualTo(ActionData.fromMessage("C-1", "a", "bc").sourceDigest());
    }

    @Test
    void refusesUnpairedSurrogatesInsteadOfSubstitutingBytes() {
        assertThatIllegalArgumentException()
                .isThrownBy(() -> ActionData.fromMessage("C-1", "Subject", "\uD800"))
                .withMessage("body cannot be encoded as UTF-8");
    }
}
