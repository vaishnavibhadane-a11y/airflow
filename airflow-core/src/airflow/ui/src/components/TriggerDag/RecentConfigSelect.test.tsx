import "@testing-library/jest-dom";
import { fireEvent, render, screen } from "@testing-library/react";
import { beforeEach, describe, expect, it, vi } from "vitest";

import { Wrapper } from "src/utils/Wrapper";

import { RecentConfigSelect } from "./RecentConfigSelect";

const getDagRunsMock = vi.hoisted(() => vi.fn());

vi.mock("react-i18next", () => ({
  useTranslation: () => ({
    // eslint-disable-next-line id-length
    t: (translationKey: string) => translationKey,
  }),
}));

vi.mock("src/queries/useConfig", () => ({
  useConfig: () => 25,
}));

vi.mock("openapi/queries", () => ({
  useDagRunServiceGetDagRuns: getDagRunsMock,
}));

describe("RecentConfigSelect", () => {
  beforeEach(() => {
    getDagRunsMock.mockReturnValue({
      data: {
        dag_runs: [
          { conf: {}, dag_run_id: "run_empty" },
          { conf: null, dag_run_id: "run_null" },
          { conf: { env: "prod", retries: 2 }, dag_run_id: "run_1" },
          { conf: { retries: 2, env: "prod" }, dag_run_id: "run_1_dup" },
          { conf: { env: "staging" }, dag_run_id: "run_2" },
        ],
      },
      isError: false,
      isLoading: false,
    });
  });

  it("filters empty configs, deduplicates equivalent objects, and emits formatted JSON", () => {
    const onSelectConfig = vi.fn();
    render(<RecentConfigSelect dagId="example_dag" onSelectConfig={onSelectConfig} />, {
      wrapper: Wrapper,
    });

    const select = screen.getByRole("combobox");
    const optionValues = Array.from(select.querySelectorAll("option")).map((opt) => opt.value);

    expect(optionValues).toEqual(["", "run_1", "run_2"]);

    fireEvent.change(select, { target: { value: "run_1" } });
    expect(onSelectConfig).toHaveBeenCalledWith(JSON.stringify({ env: "prod", retries: 2 }, undefined, 2));
  });

  it("renders nothing when all recent runs have empty or null configurations", () => {
    getDagRunsMock.mockReturnValue({
      data: {
        dag_runs: [
          { conf: {}, dag_run_id: "run_empty" },
          { conf: null, dag_run_id: "run_null" },
        ],
      },
      isError: false,
      isLoading: false,
    });

    render(<RecentConfigSelect dagId="example_dag" onSelectConfig={vi.fn()} />, {
      wrapper: Wrapper,
    });

    expect(screen.queryByRole("combobox")).not.toBeInTheDocument();
  });

  it("renders an error message when the DAG runs query fails", () => {
    getDagRunsMock.mockReturnValue({
      data: undefined,
      isError: true,
      isLoading: false,
    });

    render(<RecentConfigSelect dagId="example_dag" onSelectConfig={vi.fn()} />, {
      wrapper: Wrapper,
    });

    expect(screen.getByText("triggerDag.recentConfigs.error")).toBeInTheDocument();
  });
});
