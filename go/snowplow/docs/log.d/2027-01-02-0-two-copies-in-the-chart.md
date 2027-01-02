## 2027-01-02: running two copies

With more than one copy asked for (`replicaCount`, or `autoscaling.minReplicas` with autoscaling on) the chart now renders a PodDisruptionBudget with `maxUnavailable: 1` and a soft spread of the copies over machines. With one copy, the default, it renders what it rendered before. No new chart value.

Two copies need a gateway that sends each person always to the same one. With the Krateo Installer, the Installer makes that rule: two copies need the Installer version that makes this rule; without it people can see older data again.

The rule's text, what a lost copy means and what a second copy costs: `docs/configuration.md`, "Running two copies".
