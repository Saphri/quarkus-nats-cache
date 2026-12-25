package io.quarkiverse.nats.cache.runtime.codec;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

class ValueCodecTest {

    // In an application the recorder allows the application's packages; here, the fixtures'.
    private final ValueCodec codec = new ValueCodec(TypedJson.create(
            new CacheTypeAllowList(java.util.Set.of(ValueCodecTest.class.getPackageName()), java.util.Set.of())));

    public static final class Order {
        private String id;
        private List<Item> items;

        public Order() {
        }

        public Order(String id, List<Item> items) {
            this.id = id;
            this.items = items;
        }

        public String getId() {
            return id;
        }

        public void setId(String id) {
            this.id = id;
        }

        public List<Item> getItems() {
            return items;
        }

        public void setItems(List<Item> items) {
            this.items = items;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o)
                return true;
            if (!(o instanceof Order))
                return false;
            Order order = (Order) o;
            return java.util.Objects.equals(id, order.id) && java.util.Objects.equals(items, order.items);
        }

        @Override
        public int hashCode() {
            return 31 * java.util.Objects.hashCode(id) + java.util.Objects.hashCode(items);
        }
    }

    public static final class Item {
        private String sku;
        private int qty;

        public Item() {
        }

        public Item(String sku, int qty) {
            this.sku = sku;
            this.qty = qty;
        }

        public String getSku() {
            return sku;
        }

        public void setSku(String sku) {
            this.sku = sku;
        }

        public int getQty() {
            return qty;
        }

        public void setQty(int qty) {
            this.qty = qty;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o)
                return true;
            if (!(o instanceof Item))
                return false;
            Item item = (Item) o;
            return qty == item.qty && java.util.Objects.equals(sku, item.sku);
        }

        @Override
        public int hashCode() {
            return 31 * java.util.Objects.hashCode(sku) + qty;
        }
    }

    // --- value round-trips ----------------------------------------------------

    @Test
    void pojoValuesPreserveExactRuntimeClass() {
        Order order = new Order("o-1", List.of(new Item("sku-1", 2), new Item("sku-2", 5)));
        Object decoded = codec.decode(codec.encode(order));
        assertThat(decoded).isInstanceOf(Order.class).isEqualTo(order);
        // nested elements keep their concrete types
        List<?> items = ((Order) decoded).getItems();
        assertThat(items.get(0)).isInstanceOf(Item.class);
    }

    @Test
    void scalarAndCollectionValuesRoundTrip() {
        assertThat(codec.decode(codec.encode("hello"))).isEqualTo("hello");
        assertThat(codec.decode(codec.encode(42))).isEqualTo(42).isInstanceOf(Integer.class);
        assertThat(codec.decode(codec.encode(42L))).isInstanceOf(Long.class);
        assertThat(codec.decode(codec.encode(1.5d))).isEqualTo(1.5d);
        assertThat(codec.decode(codec.encode(Boolean.FALSE))).isEqualTo(Boolean.FALSE);

        List<String> list = List.of("a", "b");
        assertThat(codec.decode(codec.encode(list))).isEqualTo(list);

        Map<String, Object> map = new java.util.LinkedHashMap<>();
        map.put("n", 1);
        map.put("s", "x");
        assertThat(codec.decode(codec.encode(map))).isEqualTo(map);
    }

    @Test
    void valueResemblingEnvelopeRoundTripsUnambiguously() {
        // A user value whose JSON shape mimics the envelope ({@code data} member) must not be
        // confused with an actual envelope: it is embedded as the typed encoding of the {@code data} member.
        Map<String, Object> value = new java.util.LinkedHashMap<>();
        value.put("data", "x");
        value.put("other", 123L);
        assertThat(codec.decode(codec.encode(value))).isEqualTo(value);
    }

    // --- null sentinel ---------------------------------------------------------

    @Test
    void cachedNullIsStoredAsDataNullEnvelope() {
        byte[] payload = codec.encode(null);
        String json = new String(payload, java.nio.charset.StandardCharsets.UTF_8);
        assertThat(json).contains("\"data\":null");

        assertThat(codec.decode(payload)).isNull();
    }

    // --- unknown / legacy payloads ---------------------------------------------

    @Test
    void plainScalarPayloadFailsCleanly() {
        byte[] payload = "\"just a string\"".getBytes(java.nio.charset.StandardCharsets.UTF_8);
        assertThatThrownBy(() -> codec.decode(payload))
                .isInstanceOf(CacheValueException.class)
                .hasMessageContaining("envelope");
    }

    @Test
    void objectWithoutDataMemberFailsCleanly() {
        byte[] payload = "{\"foo\":1}".getBytes(java.nio.charset.StandardCharsets.UTF_8);
        assertThatThrownBy(() -> codec.decode(payload))
                .isInstanceOf(CacheValueException.class)
                .hasMessageContaining("data");
    }

    @Test
    void objectWithExtraEnvelopeMemberFailsCleanly() {
        byte[] payload = "{\"data\":null,\"foreign\":true}"
                .getBytes(java.nio.charset.StandardCharsets.UTF_8);
        assertThatThrownBy(() -> codec.decode(payload))
                .isInstanceOf(CacheValueException.class)
                .hasMessageContaining("envelope");
    }

    @Test
    void nonJsonPayloadFailsCleanly() {
        assertThatThrownBy(() -> codec.decode(new byte[] { 1, 2, 3 }))
                .isInstanceOf(CacheValueException.class);
    }

    @Test
    void nullPayloadFailsCleanly() {
        assertThatThrownBy(() -> codec.decode(null))
                .isInstanceOf(CacheValueException.class);
    }
}
