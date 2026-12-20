# Contributing to Oxia

Thank you so much for contributing to Oxia. We appreciate your time and help.
Here are some guidelines to help you get started.

## Code of Conduct

Be kind and respectful to the members of the community. Take time to educate
others who are seeking help. Harassment of any kind will not be tolerated.

## Questions

If you have questions regarding Oxia, feel free to start a new discussion: https://github.com/oxia-db/oxia/discussions/new/choose

## Filing a bug or feature

1. Before filing an issue, please check the existing issues to see if a
   similar one was already opened. If there is one already opened, feel free
   to comment on it.
1. If you believe you've found a bug, please provide detailed steps of
   reproduction, the version of Oxia and anything else you believe will be
   useful to help troubleshoot it (e.g. OS environment, configuration,
   etc...). Also state the current behavior vs. the expected behavior.
1. If you'd like to see a feature or an enhancement please create a new [idea
   discussion](https://github.com/oxia-db/oxia/discussions/new?category=ideas) with 
   a clear title and description of what the feature is and why it would be
   beneficial to the project and its users.

## Submitting changes

The tasks of the repository, e.g. building, testing and linting, are recipes of the
[`justfile`](justfile). Install [just](https://github.com/casey/just) (`brew install just`,
`cargo install just`, or see its [installation guide](https://just.systems/man/en/packages.html)),
then run `just` to list the recipes.

1. DCO: All commits must be signed off to certify the
   [Developer Certificate of Origin](https://developercertificate.org/). Use
   `git commit -s` to add the `Signed-off-by` trailer to your commits. The
   DCO check on the Pull Request (PR) will fail if any commit is missing it.
1. Tests: If you are submitting code, please ensure you have adequate tests
   for the feature. Tests can be run via `just test`.
1. Since this is golang project, ensure the new code is properly formatted to
   ensure code consistency. Run `just lint`.

### Changes by maintainers

To save review round trips, a maintainer may change a pull request directly instead of asking for each change in
review comments. In that case, the maintainer:

1. Comments on the pull request first, saying what will change and why.
1. Pushes the changes as new commits to the branch of the pull request, signed off as usual, so that the original
   commits and their author stay in the history.
1. Updates the title and the description to match, if needed.

Keep "Allow edits by maintainers" enabled on pull requests from forks. If you disagree with a change, say so on the
pull request.

### Quick steps to contribute

1. Fork the project.
1. Download your fork to your PC (`git clone https://github.com/your_username/oxia && cd oxia`)
1. Create your feature branch (`git checkout -b my-new-feature`)
1. Make changes and run tests (`just test`)
1. Add them to staging (`git add .`)
1. Commit your changes (`git commit -s -m 'Add some feature'`)
1. Push to the branch (`git push origin my-new-feature`)
1. Create new pull request
