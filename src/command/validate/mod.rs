use argh::FromArgs;

#[derive(FromArgs, PartialEq, Debug)]
#[argh(
    subcommand,
    name = "validate",
    description = "Load and check the configuration as a start or a reload does, then exit"
)]
pub struct Options {}
