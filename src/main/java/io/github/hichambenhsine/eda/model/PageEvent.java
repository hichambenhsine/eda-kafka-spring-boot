package io.github.hichambenhsine.eda.model;

import java.util.Date;

/**
 * A single visit to a page, as observed by the tracking layer.
 *
 * @param name     page identifier, for example {@code P1} or {@code P2}
 * @param user     identifier of the visitor
 * @param date     instant at which the visit was recorded
 * @param duration visit duration in milliseconds
 */
public record PageEvent(String name, String user, Date date, long duration) {
}
