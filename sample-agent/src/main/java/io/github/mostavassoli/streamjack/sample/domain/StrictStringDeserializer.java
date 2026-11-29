package io.github.mostavassoli.streamjack.sample.domain;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonToken;
import com.fasterxml.jackson.databind.DeserializationContext;
import com.fasterxml.jackson.databind.deser.std.StdDeserializer;
import java.io.IOException;

/**
 * Accepts only a JSON string. Default coercion would turn {@code 123} and {@code "123"} into the same value, so two
 * different wire messages could share one business key. JSON {@code null} is handled by Jackson before this runs and
 * means "absent".
 */
public final class StrictStringDeserializer extends StdDeserializer<String> {

    private static final long serialVersionUID = 1L;

    public StrictStringDeserializer() {
        super(String.class);
    }

    @Override
    public String deserialize(JsonParser parser, DeserializationContext context) throws IOException {
        if (parser.currentToken() != JsonToken.VALUE_STRING) {
            return (String) context.handleUnexpectedToken(String.class, parser);
        }
        return parser.getText();
    }
}
