/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.iceberg.expressions;

import java.util.UUID;
import org.apache.iceberg.types.Comparators;
import org.apache.iceberg.types.Types;

/**
 * Checks for UUID bounds that may have been produced by comparing UUIDs as signed values.
 *
 * <p>Metadata does not record which order was used, so a file can be skipped, or matched entirely,
 * only if that is correct in both orders.
 */
class SignedUUIDBounds {
  private SignedUUIDBounds() {}

  /**
   * Returns true if the bounds are out of order in unsigned order, so they must be treated as
   * unknown.
   */
  static boolean areInverted(Object lower, Object upper) {
    return lower != null
        && upper != null
        && Comparators.forType(Types.UUIDType.get()).compare(lower, upper) > 0;
  }

  /** Returns true if bounds are known and a value within them may match in signed order. */
  static boolean mayMatch(BoundPredicate<?> pred, Object lowerBound, Object upperBound) {
    if (!(lowerBound instanceof UUID lower) || !(upperBound instanceof UUID upper)) {
      return false;
    }

    return switch (pred.op()) {
      case LT -> lower.compareTo(literal(pred)) < 0;
      case LT_EQ -> lower.compareTo(literal(pred)) <= 0;
      case GT -> upper.compareTo(literal(pred)) > 0;
      case GT_EQ -> upper.compareTo(literal(pred)) >= 0;
      case EQ -> isWithin(literal(pred), lower, upper);
      case IN ->
          pred.asSetPredicate().literalSet().stream()
              .anyMatch(value -> isWithin((UUID) value, lower, upper));
      default -> false;
    };
  }

  /** Returns true if bounds are unknown or all values within them match in signed order. */
  static boolean mustMatch(BoundPredicate<?> pred, Object lowerBound, Object upperBound) {
    if (!(lowerBound instanceof UUID lower) || !(upperBound instanceof UUID upper)) {
      return true;
    }

    return switch (pred.op()) {
      case LT -> upper.compareTo(literal(pred)) < 0;
      case LT_EQ -> upper.compareTo(literal(pred)) <= 0;
      case GT -> lower.compareTo(literal(pred)) > 0;
      case GT_EQ -> lower.compareTo(literal(pred)) >= 0;
      case NOT_EQ -> !isWithin(literal(pred), lower, upper);
      case NOT_IN ->
          pred.asSetPredicate().literalSet().stream()
              .noneMatch(value -> isWithin((UUID) value, lower, upper));
      default -> true;
    };
  }

  private static UUID literal(BoundPredicate<?> pred) {
    return (UUID) pred.asLiteralPredicate().literal().value();
  }

  private static boolean isWithin(UUID value, UUID lower, UUID upper) {
    return lower.compareTo(value) <= 0 && upper.compareTo(value) >= 0;
  }
}
