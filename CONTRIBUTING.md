# Contributing to Alloy Reorg Monitor

Thank you for your interest in contributing to Alloy Reorg Monitor! We welcome contributions from the community.

## Getting Started

1. Fork the repository
2. Clone your fork: `git clone https://github.com/YOUR_USERNAME/alloy-reorg-monitor.git`
3. Create a new branch: `git checkout -b my-feature`
4. Make your changes
5. Run tests: `cargo test`
6. Commit your changes: `git commit -am 'Add new feature'`
7. Push to your fork: `git push origin my-feature`
8. Create a Pull Request

## Development Setup

```bash
# Install Rust (if not already installed)
curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh

# Clone the repository
git clone https://github.com/alloy-rs/alloy-reorg-monitor.git
cd alloy-reorg-monitor

# Build the project
cargo build

# Run tests
cargo test

# Run the example
cargo run --example anvil_reorg_demo
```

## Code Style

- Follow standard Rust conventions
- Use `cargo fmt` to format your code
- Use `cargo clippy` to check for common mistakes
- Add documentation for public APIs
- Include tests for new functionality

## Testing

### Unit Tests

Run unit tests with:
```bash
cargo test
```

### Integration Tests with Anvil

1. Start Anvil in one terminal:
   ```bash
   anvil
   ```

2. Run the integration test:
   ```bash
   cargo run --example anvil_reorg_demo
   ```

3. Trigger a reorg:
   ```bash
   cast rpc anvil_reorg 5 3
   ```

## Pull Request Process

1. **Update Documentation**: Update the README.md with details of changes to the interface
2. **Add Tests**: Include tests that cover your changes
3. **Update CHANGELOG**: Add a note about your changes to CHANGELOG.md
4. **Pass CI**: Ensure all tests pass and code is properly formatted
5. **Review**: Request review from maintainers

## Reporting Issues

Please use the GitHub issue tracker to report bugs or request features. When reporting bugs, please include:

- Rust version (`rustc --version`)
- Operating system
- Steps to reproduce the issue
- Expected behavior
- Actual behavior

## Code of Conduct

### Our Pledge

We pledge to make participation in our project a harassment-free experience for everyone, regardless of age, body size, disability, ethnicity, sex characteristics, gender identity and expression, level of experience, education, socio-economic status, nationality, personal appearance, race, religion, or sexual identity and orientation.

### Our Standards

Examples of behavior that contributes to creating a positive environment include:

- Using welcoming and inclusive language
- Being respectful of differing viewpoints and experiences
- Gracefully accepting constructive criticism
- Focusing on what is best for the community
- Showing empathy towards other community members

### Enforcement

Instances of abusive, harassing, or otherwise unacceptable behavior may be reported by contacting the project team. All complaints will be reviewed and investigated and will result in a response that is deemed necessary and appropriate to the circumstances.

## License

By contributing, you agree that your contributions will be licensed under the same terms as the project (MIT OR Apache-2.0).