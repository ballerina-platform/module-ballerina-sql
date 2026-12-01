/*
 *  Copyright (c) 2021, WSO2 Inc. (http://www.wso2.org) All Rights Reserved.
 *
 *  WSO2 Inc. licenses this file to you under the Apache License,
 *  Version 2.0 (the "License"); you may not use this file except
 *  in compliance with the License.
 *  You may obtain a copy of the License at
 *
 *  http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing,
 *  software distributed under the License is distributed on an
 *  "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 *  KIND, either express or implied.  See the License for the
 *  specific language governing permissions and limitations
 *  under the License.
 */

package io.ballerina.stdlib.sql.datasource;

import io.ballerina.runtime.api.values.BMap;
import io.ballerina.runtime.api.values.BString;
import io.ballerina.runtime.api.values.BValue;
import io.ballerina.runtime.internal.values.MapValueImpl;
import io.ballerina.stdlib.sql.TestUtils;
import org.testng.annotations.Test;

import java.lang.reflect.Field;

import static io.ballerina.runtime.api.utils.StringUtils.fromString;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotEquals;
import static org.testng.Assert.assertTrue;

/**
 * PoolKey class test.
 *
 * @since 0.6.0-beta.2
 */
public class PoolKeyTest {
    @Test
    void poolKeyConstructorTest() {
        BMap<BString, Boolean> options = new MapValueImpl<>();
        options.put(fromString("booleanValue"), true);
        PoolKey poolKey = new PoolKey("JDBC_URL", options, null, null, null);
        assertTrue(poolKey.equals(poolKey));
    }

    @Test
    void poolKeyConstructorTest1() {
        BMap<BString, Boolean> options = new MapValueImpl<>();
        options.put(fromString("booleanValue"), true);
        PoolKey poolKey = new PoolKey("JDBC_URL", options, null, null, null);
        assertFalse(poolKey.equals(1));
    }

    @Test
    void hashCodeTest() {
        BMap<BString, Boolean> options = new MapValueImpl<>();
        options.put(fromString("booleanValue"), true);
        PoolKey poolKey = new PoolKey("JDBC_URL", options, null, null, null);
        assertEquals(poolKey.hashCode(), 189142783);
    }

    @Test
    void hashCodeTest1() {
        BMap<BString, Double> options = new MapValueImpl<>();
        options.put(fromString("floatValue"), 1.2);
        PoolKey poolKey = new PoolKey("JDBC_URL", options, null, null, null);
        assertEquals(poolKey.hashCode(), 1498080468);
    }

    @Test
    void hashCodeTest2() {
        BMap<BString, BValue> options = new MapValueImpl<>();
        options.put(fromString("charValue"), TestUtils.getMockBValueJson());
        PoolKey poolKey = new PoolKey("JDBC_URL", options, null, null, null);
        try {
            poolKey.hashCode();
        } catch (AssertionError e) {
            assertEquals(e.getMessage(), "type json shouldn't have occurred");
        }
    }

    @Test
    void hashCodeTest3() {
        BMap<BString, Character> options = new MapValueImpl<>();
        options.put(fromString("floatValue"), 'a');
        PoolKey poolKey = new PoolKey("JDBC_URL", options, null, null, null);
        assertEquals(poolKey.hashCode(), -1640563501);
    }

    @Test
    void optionsEqualTest() {
        BMap<BString, Double> options = new MapValueImpl<>();
        options.put(fromString("floatValue"), 1.2);
        PoolKey poolKey = new PoolKey("JDBC_URL", options, null, null, null);
        BMap<BString, Double> options1 = new MapValueImpl<>();
        options1.put(fromString("floatValue"), 1.3);
        PoolKey poolKey1 = new PoolKey("JDBC_URL", options1, null, null, null);
        assertFalse(poolKey.equals(poolKey1));

        PoolKey poolKey2 = new PoolKey("JDBC_URL", null, null, null, null);
        assertFalse(poolKey.equals(poolKey2));

        BMap<BString, Double> options2 = new MapValueImpl<>();
        PoolKey poolKey3 = new PoolKey("JDBC_URL", options2, null, null, null);
        assertFalse(poolKey.equals(poolKey3));

    }

    @Test
    void identityEqualTest() {
        PoolKey poolKey = new PoolKey("JDBC_URL", null, "user", "password", "ds.Class");
        PoolKey samePoolKey = new PoolKey("JDBC_URL", null, "user", "password", "ds.Class");
        assertEquals(poolKey, samePoolKey);
        assertEquals(poolKey.hashCode(), samePoolKey.hashCode());

        PoolKey noIdentity = new PoolKey("JDBC_URL", null, null, null, null);
        PoolKey sameNoIdentity = new PoolKey("JDBC_URL", null, null, null, null);
        assertEquals(noIdentity, sameNoIdentity);
        assertEquals(noIdentity.hashCode(), sameNoIdentity.hashCode());
    }

    @Test
    @SuppressWarnings("deprecation")
    void legacyConstructorTest() {
        BMap<BString, Boolean> options = new MapValueImpl<>();
        options.put(fromString("booleanValue"), true);
        assertEquals(new PoolKey("JDBC_URL", options), new PoolKey("JDBC_URL", options, null, null, null));
    }

    @Test
    void identityNotEqualTest() {
        PoolKey poolKey = new PoolKey("JDBC_URL", null, "user", "password", "ds.Class");
        assertNotEquals(poolKey, new PoolKey("JDBC_URL", null, "other", "password", "ds.Class"));
        assertNotEquals(poolKey, new PoolKey("JDBC_URL", null, null, "password", "ds.Class"));
        assertNotEquals(poolKey, new PoolKey("JDBC_URL", null, "user", "wrong", "ds.Class"));
        assertNotEquals(poolKey, new PoolKey("JDBC_URL", null, "user", null, "ds.Class"));
        assertNotEquals(poolKey, new PoolKey("JDBC_URL", null, "user", "password", "other.Class"));
        assertNotEquals(poolKey, new PoolKey("JDBC_URL", null, "user", "password", null));
        assertNotEquals(new PoolKey("JDBC_URL", null, "user", "", null),
                new PoolKey("JDBC_URL", null, "user", null, null));
    }

    @Test
    void passwordNotRetainedTest() throws IllegalAccessException {
        PoolKey poolKey = new PoolKey("JDBC_URL", null, "user", "s3cret-password", null);
        for (Field field : PoolKey.class.getDeclaredFields()) {
            field.setAccessible(true);
            Object value = field.get(poolKey);
            if (value instanceof String) {
                assertFalse(((String) value).contains("s3cret-password"), field.getName());
            }
        }
    }

    @Test
    void optionsAbsentAndEmptyTest() {
        BMap<BString, Object> empty = new MapValueImpl<>();
        PoolKey absent = new PoolKey("JDBC_URL", null, "user", "password", null);
        PoolKey emptyOptions = new PoolKey("JDBC_URL", empty, "user", "password", null);
        assertNotEquals(absent, emptyOptions);
        BMap<BString, Object> otherEmpty = new MapValueImpl<>();
        assertEquals(emptyOptions, new PoolKey("JDBC_URL", otherEmpty, "user", "password", null));
    }
}
