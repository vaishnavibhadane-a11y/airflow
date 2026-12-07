import { Box, Field, NativeSelect, Text } from "@chakra-ui/react";
import { useMemo, useState } from "react";
import { useTranslation } from "react-i18next";

import { useDagRunServiceGetDagRuns } from "openapi/queries";
import type { DAGRunResponse } from "openapi/requests/types.gen";
import { useConfig } from "src/queries/useConfig";

type RecentConfigOption = {
  formattedJson: string;
  id: string;
  label: string;
};

type RecentConfigSelectProps = {
  readonly dagId: string;
  readonly onSelectConfig: (formattedConfig: string) => void;
  readonly open?: boolean;
};

const normalizeConfig = (conf: DAGRunResponse["conf"]): { canonical: string; formatted: string } | null => {
  try {
    if (!conf || typeof conf !== "object" || Array.isArray(conf)) {
      return null;
    }
    const keys = Object.keys(conf);

    if (keys.length === 0) {
      return null;
    }
    const sortedEntries = keys.sort().reduce<Record<string, unknown>>((acc, key) => {
      acc[key] = (conf as Record<string, unknown>)[key];

      return acc;
    }, {});

    return {
      canonical: JSON.stringify(sortedEntries),
      formatted: JSON.stringify(conf, undefined, 2),
    };
  } catch {
    return null;
  }
};

export const RecentConfigSelect = ({ dagId, onSelectConfig, open = true }: RecentConfigSelectProps) => {
  const { t: translate } = useTranslation("components");

  const [selectionError, setSelectionError] = useState<string | undefined>(undefined);
  const [selectedRunId, setSelectedRunId] = useState<string>("");

  const configuredLimit = useConfig("recent_config_runs_limit");
  const envFallbackLimit = Number(import.meta.env.VITE_RECENT_CONFIG_RUNS_LIMIT);
  const runsLimit =
    typeof configuredLimit === "number" && configuredLimit > 0
      ? configuredLimit
      : Number.isFinite(envFallbackLimit) && envFallbackLimit > 0
        ? envFallbackLimit
        : 25;

  const { data, isError, isLoading } = useDagRunServiceGetDagRuns(
    {
      dagId,
      limit: runsLimit,
      orderBy: ["-run_after"],
    },
    undefined,
    { enabled: open && Boolean(dagId) },
  );

  const options = useMemo<Array<RecentConfigOption>>(() => {
    try {
      const runs = data?.dag_runs ?? [];
      const seen = new Set<string>();
      const distinctOptions: Array<RecentConfigOption> = [];

      for (const run of runs) {
        const normalized = normalizeConfig(run.conf);

        if (normalized && !seen.has(normalized.canonical)) {
          seen.add(normalized.canonical);

          const compactPreview = normalized.canonical.slice(0, 60);
          const suffix = normalized.canonical.length > 60 ? "..." : "";

          distinctOptions.push({
            formattedJson: normalized.formatted,
            id: run.dag_run_id,
            label: `${run.dag_run_id} — ${compactPreview}${suffix}`,
          });
        }
      }

      return distinctOptions;
    } catch {
      return [];
    }
  }, [data?.dag_runs]);

  const handleChange = (runId: string) => {
    setSelectedRunId(runId);
    setSelectionError(undefined);

    if (!runId) {
      return;
    }

    try {
      const match = options.find((item) => item.id === runId);

      if (!match) {
        return;
      }
      JSON.parse(match.formattedJson);
      onSelectConfig(match.formattedJson);
    } catch {
      setSelectionError(translate("triggerDag.recentConfigs.parseError"));
    }
  };

  if (isError) {
    return (
      <Text color="fg.error" fontSize="xs" mb={3}>
        {translate("triggerDag.recentConfigs.error")}
      </Text>
    );
  }

  if (!isLoading && options.length === 0) {
    return undefined;
  }

  return (
    <Box mb={2}>
      <Field.Root invalid={Boolean(selectionError)}>
        <Field.Label fontSize="sm">{translate("triggerDag.recentConfigs.label")}</Field.Label>
        <NativeSelect.Root disabled={isLoading}>
          <NativeSelect.Field
            aria-label={translate("triggerDag.recentConfigs.label")}
            onChange={(event) => handleChange(event.target.value)}
            value={selectedRunId}
          >
            <option value="">{translate("triggerDag.recentConfigs.placeholder")}</option>
            {options.map((option) => (
              <option key={option.id} value={option.id}>
                {option.label}
              </option>
            ))}
          </NativeSelect.Field>
          <NativeSelect.Indicator />
        </NativeSelect.Root>
        {selectionError === undefined ? undefined : <Field.ErrorText>{selectionError}</Field.ErrorText>}
      </Field.Root>
    </Box>
  );
};
