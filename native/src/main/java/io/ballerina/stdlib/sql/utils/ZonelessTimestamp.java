/*
 * Copyright (c) 2026, Choreo Labs LLC. (https://choreolabs.com).
 *
 * Choreo Labs licenses this file to you under the Apache License,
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

package io.ballerina.stdlib.sql.utils;

import java.sql.Timestamp;
import java.time.LocalDateTime;
import java.util.Locale;

/**
 * A {@link Timestamp} that keeps the date and time fields read from a {@code TIMESTAMP} value.
 * <p>
 * {@link #toLocalDateTime()} and {@link #toString()} return those fields even when they fall in a
 * daylight-saving gap of the JVM default time zone, where a plain {@code Timestamp} moves them.
 *
 * @since 1.20.0
 */
public final class ZonelessTimestamp extends Timestamp {

    private static final long serialVersionUID = 1L;

    private final LocalDateTime localDateTime;

    /**
     * Creates a timestamp with the given date and time fields.
     *
     * @param localDateTime the date and time fields
     */
    public ZonelessTimestamp(LocalDateTime localDateTime) {
        super(Timestamp.valueOf(localDateTime).getTime());
        setNanos(localDateTime.getNano());
        this.localDateTime = localDateTime;
    }

    @Override
    public LocalDateTime toLocalDateTime() {
        return localDateTime;
    }

    @Override
    public String toString() {
        String text = String.format(Locale.ROOT, "%04d-%02d-%02d %02d:%02d:%02d", localDateTime.getYear(),
                localDateTime.getMonthValue(), localDateTime.getDayOfMonth(), localDateTime.getHour(),
                localDateTime.getMinute(), localDateTime.getSecond());
        int nanos = localDateTime.getNano();
        if (nanos == 0) {
            return text + ".0";
        }
        return text + "." + String.format(Locale.ROOT, "%09d", nanos).replaceFirst("0+$", "");
    }
}
