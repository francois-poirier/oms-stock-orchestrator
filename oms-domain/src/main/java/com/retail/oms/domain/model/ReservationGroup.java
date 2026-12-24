package com.retail.oms.domain.model;

import com.retail.oms.domain.exception.InvalidValueException;

import java.util.Comparator;
import java.util.List;
import java.util.Optional;
import java.util.stream.Collectors;

/** All lines of one checkout, including short-picked lines and their replacements. */
public record ReservationGroup(ReservationGroupId id, List<Reservation> lines) {

    public ReservationGroup {
        lines = List.copyOf(lines);
        if (lines.isEmpty()) {
            throw new InvalidValueException("a reservation group needs at least one line");
        }
        for (Reservation line : lines) {
            if (!line.groupId().equals(id)) {
                throw new InvalidValueException("line " + line.id() + " belongs to another group");
            }
        }
    }

    public static List<ReservationGroup> groupsOf(List<Reservation> reservations) {
        return reservations.stream()
                .collect(Collectors.groupingBy(Reservation::groupId))
                .entrySet().stream()
                .map(e -> new ReservationGroup(e.getKey(), e.getValue()))
                .toList();
    }

    /** The newest group still containing a line in the given status. */
    public static Optional<ReservationGroup> latestWith(ReservationStatus status, List<ReservationGroup> groups) {
        return groups.stream().filter(g -> !g.linesIn(status).isEmpty())
                .max(Comparator.comparing(g -> g.lines().getFirst().createdAt()));
    }

    public static ReservationGroup latest(List<ReservationGroup> groups) {
        return groups.stream().max(Comparator.comparing(g -> g.lines().getFirst().createdAt())).orElseThrow();
    }

    public List<Reservation> linesIn(ReservationStatus status) {
        return lines.stream().filter(l -> l.status() == status).toList();
    }

    /** The first active line, or the first line when none is active. */
    public Reservation representative() {
        return lines.stream().filter(l -> l.status().isActive()).findFirst().orElseGet(lines::getFirst);
    }
}
