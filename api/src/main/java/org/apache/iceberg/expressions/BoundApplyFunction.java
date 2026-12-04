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

import java.util.List;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.relocated.com.google.common.base.Joiner;
import org.apache.iceberg.relocated.com.google.common.collect.Streams;
import org.apache.iceberg.types.Type;

public class BoundApplyFunction<T> implements BoundApply<T> {
  private static final Joiner COMMA = Joiner.on(", ");

  private final BoundFunctionReference<?> functionReference;
  private final List<Expression> arguments;

  BoundApplyFunction(BoundFunctionReference<?> functionReference, List<Expression> arguments) {
    this.functionReference = functionReference;
    this.arguments = arguments;
  }

  @Override
  public BoundFunctionReference<?> function() {
    return functionReference;
  }

  @Override
  public List<Expression> arguments() {
    return arguments;
  }

  @Override
  public Type type() {
    return functionReference.type();
  }

  @Override
  public boolean isEquivalentTo(Expression other) {
    if (other instanceof BoundApplyFunction<?> apply) {
      return functionReference.equals(apply.functionReference)
          && Streams.zip(arguments.stream(), apply.arguments.stream(), Expression::isEquivalentTo)
              .allMatch(Boolean::valueOf);
    }

    return false;
  }

  @Override
  public T eval(StructLike struct) {
    throw new UnsupportedOperationException("Cannot evaluate apply");
  }

  @Override
  public String toString() {
    return functionReference + "(" + COMMA.join(arguments) + ")";
  }
}
