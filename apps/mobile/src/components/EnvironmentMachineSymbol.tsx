import { ENVIRONMENT_MACHINE_KIND_LABELS } from "@t3tools/client-runtime/environment-identity";
import type { EnvironmentMachineKind } from "@t3tools/contracts/environment";
import { useMessages } from "gt-react-native";

import { ENVIRONMENT_MACHINE_SYMBOLS } from "./environment-machine-symbols";
import { SymbolView } from "./ui/AppSymbol";

export { ENVIRONMENT_MACHINE_SYMBOLS };

export function EnvironmentMachineSymbol(props: {
  readonly kind: EnvironmentMachineKind;
  readonly size: number;
  readonly tintColorClassName: string;
}) {
  const m = useMessages();
  return (
    <SymbolView
      accessibilityLabel={m(ENVIRONMENT_MACHINE_KIND_LABELS[props.kind])}
      name={ENVIRONMENT_MACHINE_SYMBOLS[props.kind]}
      size={props.size}
      tintColorClassName={props.tintColorClassName}
      type="monochrome"
    />
  );
}
