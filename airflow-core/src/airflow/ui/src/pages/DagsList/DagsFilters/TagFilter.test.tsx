/*!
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
import "@testing-library/jest-dom";
import { render, screen } from "@testing-library/react";
import type { CSSProperties, PropsWithChildren } from "react";
import { describe, expect, it, vi } from "vitest";

import { TagFilter } from "./TagFilter";

type BoxProps = PropsWithChildren<{
  readonly flex?: string;
  readonly maxWidth?: string;
  readonly minWidth?: string;
}>;

vi.mock("react-i18next", () => ({
  useTranslation: () => ({
    // eslint-disable-next-line id-length
    t: (key: string) => key,
  }),
}));

vi.mock("@chakra-ui/react", () => ({
  Box: ({ children, flex, maxWidth, minWidth }: BoxProps) => (
    <div
      data-flex={flex}
      data-max-width={maxWidth}
      data-min-width={minWidth}
      data-testid="tag-filter"
    >
      {children}
    </div>
  ),
  Field: {
    Root: ({ children }: PropsWithChildren) => <div>{children}</div>,
  },
  HStack: ({ children }: PropsWithChildren) => <div>{children}</div>,
  Text: ({ children }: PropsWithChildren) => <span>{children}</span>,
}));

vi.mock("src/components/ui", () => ({
  Switch: () => <button aria-label="Tag match mode" type="button" />,
}));

vi.mock("chakra-react-select", () => ({
  Select: ({
    chakraStyles,
  }: {
    readonly chakraStyles: { readonly container: (provided: CSSProperties) => CSSProperties };
  }) => {
    const containerStyles = chakraStyles.container({});

    return (
      <div
        data-max-width={containerStyles.maxWidth}
        data-min-width={containerStyles.minWidth}
        data-testid="select-container"
        data-width={containerStyles.width}
      />
    );
  },
}));

describe("TagFilter", () => {
  it("grows and shrinks dynamically without a hardcoded maxWidth", () => {
    render(
      <TagFilter
        onMenuScrollToBottom={vi.fn()}
        onMenuScrollToTop={vi.fn()}
        onSelectTagsChange={vi.fn()}
        onTagModeChange={vi.fn()}
        onUpdate={vi.fn()}
        selectedTags={[]}
        tagFilterMode="any"
        tags={["example"]}
      />,
    );

    const wrapper = screen.getByTestId("tag-filter");

    expect(wrapper).toHaveAttribute("data-flex", "1");
    expect(wrapper).toHaveAttribute("data-min-width", "64px");
    expect(wrapper).not.toHaveAttribute("data-max-width");

    const selectContainer = screen.getByTestId("select-container");

    expect(selectContainer).toHaveAttribute("data-width", "100%");
    expect(selectContainer).toHaveAttribute("data-min-width", "64");
    expect(selectContainer).not.toHaveAttribute("data-max-width");
  });
});
