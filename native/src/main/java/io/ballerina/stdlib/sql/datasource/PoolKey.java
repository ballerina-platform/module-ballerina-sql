/*
 * Copyright (c) 2020, WSO2 Inc. (http://www.wso2.org) All Rights Reserved.
 *
 * WSO2 Inc. licenses this file to you under the Apache License,
 * Version 2.0 (the "License"); you may not use this file except
 * in compliance with the License.
 * You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied. See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package io.ballerina.stdlib.sql.datasource;

import io.ballerina.runtime.api.types.Type;
import io.ballerina.runtime.api.types.TypeTags;
import io.ballerina.runtime.api.utils.TypeUtils;
import io.ballerina.runtime.api.values.BMap;
import io.ballerina.runtime.api.values.BString;
import io.ballerina.runtime.api.values.BValue;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Arrays;
import java.util.Map;
import java.util.Objects;

/**
 * The key that uniquely identifies a connection pool encapsulated by {@link SQLDatasource}.
 *
 * @since 1.2.0
 */
public final class PoolKey {
    private final String jdbcUrl;
    private final BMap<BString, ?> options;
    private final String user;
    private final byte[] passwordDigest;
    private final String datasourceName;

    /**
     * Creates the key of a connection pool without a client identity.
     *
     * @param jdbcUrl the JDBC URL
     * @param options the driver options, or null
     * @deprecated Use {@link #PoolKey(String, BMap, String, String, String)}, which also identifies the client.
     */
    @Deprecated
    public PoolKey(String jdbcUrl, BMap<BString, ?> options) {
        this(jdbcUrl, options, null, null, null);
    }

    /**
     * Creates the key of a connection pool.
     *
     * @param jdbcUrl        the JDBC URL
     * @param options        the driver options, or null
     * @param user           the user, or null
     * @param password       the password, or null; only its SHA-256 digest is kept
     * @param datasourceName the data source class name, or null
     */
    public PoolKey(String jdbcUrl, BMap<BString, ?> options, String user, String password,
                   String datasourceName) {
        this.jdbcUrl = jdbcUrl;
        this.options = options;
        this.user = user;
        this.passwordDigest = password == null ? null : sha256(password);
        this.datasourceName = datasourceName;
    }

    @Override
    public boolean equals(Object obj) {
        if (obj == this) {
            return true;
        }
        if (!(obj instanceof PoolKey)) {
            return false;
        }
        PoolKey other = (PoolKey) obj;
        return Objects.equals(jdbcUrl, other.jdbcUrl) && Objects.equals(user, other.user)
                && Arrays.equals(passwordDigest, other.passwordDigest)
                && Objects.equals(datasourceName, other.datasourceName) && optionsEqual(other);
    }

    @Override
    public int hashCode() {
        int hashCode = 17;
        hashCode = hashCode * 31 + Objects.hashCode(jdbcUrl);
        if (options != null) {
            hashCode = 31 * hashCode + calculateDbOptionsHashCode();
        }
        hashCode = 31 * hashCode + Objects.hashCode(user);
        hashCode = 31 * hashCode + Arrays.hashCode(passwordDigest);
        hashCode = 31 * hashCode + Objects.hashCode(datasourceName);
        return hashCode;
    }

    private static byte[] sha256(String value) {
        try {
            return MessageDigest.getInstance("SHA-256").digest(value.getBytes(StandardCharsets.UTF_8));
        } catch (NoSuchAlgorithmException e) {
            // Every Java platform is required to support SHA-256.
            throw new IllegalStateException(e);
        }
    }

    private int calculateDbOptionsHashCode() {
        int hashCode = 17;
        for (Map.Entry<BString, ?> entry : options.entrySet()) {
            int keyHashCode = entry.getKey().hashCode();
            Object value = entry.getValue();
            int valueHashCode;
            Objects.requireNonNull(value, "type null shouldn't have occurred");
            if (value instanceof BValue || value instanceof Number
                    || value instanceof String || value instanceof Boolean) {
                Type type = TypeUtils.getType(value);
                int typeTag = type.getTag();
                switch (typeTag) {
                    case TypeTags.STRING_TAG:
                    case TypeTags.DECIMAL_TAG:
                        valueHashCode = value.hashCode();
                        break;
                    case TypeTags.BYTE_TAG:
                    case TypeTags.INT_TAG:
                        // Assert to convince spotbugs that value is a number
                        assert value instanceof Number;
                        long longValue = (Long) value;
                        valueHashCode = (int) (longValue ^ (longValue >>> 32));
                        break;
                    case TypeTags.FLOAT_TAG:
                        assert value instanceof Double;
                        long longValueConvertedFromDouble = Double.doubleToLongBits((Double) value);
                        valueHashCode = (int) (longValueConvertedFromDouble ^ (longValueConvertedFromDouble >>> 32));
                        break;
                    case TypeTags.BOOLEAN_TAG:
                        assert value instanceof Boolean;
                        valueHashCode = ((Boolean) value ? 1 : 0);
                        break;
                    default:
                        throw new AssertionError("type " + type.getName() + " shouldn't have occurred");
                }
            } else {
                valueHashCode = value.hashCode();
            }

            hashCode = hashCode + keyHashCode + valueHashCode;
        }
        return hashCode;
    }

    private boolean optionsEqual(PoolKey anotherPoolKey) {
        BMap<BString, ?> anotherDbOptions = anotherPoolKey.options;
        if (options == null && anotherDbOptions == null) {
            return true;
        }
        if (options == null || anotherDbOptions == null) {
            return false;
        }
        if (this.options.size() != anotherDbOptions.size()) {
            return false;
        }
        for (Map.Entry<BString, ?> entry : options.entrySet()) {
            if (!entry.getValue().equals(anotherDbOptions.get(entry.getKey()))) {
                return false;
            }
        }
        return true;
    }
}
