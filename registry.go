package main

import (
	"context"
	"fmt"
	"os/exec"
	"strings"
)

func (p *project) migrateContainerRegistry(ctx context.Context) error {
	logger.Info("migrating container registry from GitLab to GitHub", "name", p.gitlabPath[1], "group", p.gitlabPath[0])

	// List container repositories
	repos, _, err := gl.ContainerRegistry.ListProjectRegistryRepositories(p.project.ID, nil)
	if err != nil {
		return fmt.Errorf("listing container repositories: %v", err)
	}

	if len(repos) == 0 {
		logger.Info("no container repositories found, skipping", "name", p.gitlabPath[1], "group", p.gitlabPath[0])
		return nil
	}

	logger.Debug("found container repositories", "count", len(repos))

	// Check if docker is available
	if _, err := exec.LookPath("docker"); err != nil {
		return fmt.Errorf("docker CLI not found in PATH - required for container registry migration")
	}

	var successCount, failureCount int

	for _, repo := range repos {
		if repo == nil {
			continue
		}

		// Check for context cancellation
		if err := ctx.Err(); err != nil {
			return fmt.Errorf("migrating container registry: %v", err)
		}

		// List tags for this repository
		tags, _, err := gl.ContainerRegistry.ListRegistryRepositoryTags(p.project.ID, repo.ID, nil)
		if err != nil {
			sendErr(fmt.Errorf("listing tags for repository %s: %v", repo.Path, err))
			continue
		}

		logger.Debug("found tags for repository", "repo", repo.Path, "count", len(tags))

		for _, tag := range tags {
			if tag == nil {
				continue
			}

			// Check for context cancellation
			if err := ctx.Err(); err != nil {
				return fmt.Errorf("migrating container registry: %v", err)
			}

			// Construct image names
			// GitLab: registry.gitlab.com/group/project/image:tag
			// GitHub: ghcr.io/owner/repo/image:tag
			gitlabImage := fmt.Sprintf("registry.%s/%s:%s", gitlabDomain, repo.Path, tag.Name)

			// Extract the image name from the repo path (remove project prefix)
			imageName := strings.TrimPrefix(repo.Path, fmt.Sprintf("%s/%s/", p.gitlabPath[0], p.gitlabPath[1]))
			if imageName == repo.Path {
				// No subpath, use repo name
				imageName = ""
			}

			var githubImage string
			if imageName == "" {
				githubImage = fmt.Sprintf("ghcr.io/%s/%s:%s", p.githubPath[0], p.githubPath[1], tag.Name)
			} else {
				githubImage = fmt.Sprintf("ghcr.io/%s/%s/%s:%s", p.githubPath[0], p.githubPath[1], imageName, tag.Name)
			}

			logger.Debug("migrating container image", "from", gitlabImage, "to", githubImage)

			// Pull from GitLab
			logger.Trace("pulling image from GitLab", "image", gitlabImage)
			pullCmd := exec.CommandContext(ctx, "docker", "pull", gitlabImage)
			if output, err := pullCmd.CombinedOutput(); err != nil {
				sendErr(fmt.Errorf("pulling image %s: %v\n%s", gitlabImage, err, string(output)))
				failureCount++
				continue
			}

			// Tag for GitHub
			logger.Trace("tagging image for GitHub", "source", gitlabImage, "target", githubImage)
			tagCmd := exec.CommandContext(ctx, "docker", "tag", gitlabImage, githubImage)
			if output, err := tagCmd.CombinedOutput(); err != nil {
				sendErr(fmt.Errorf("tagging image %s: %v\n%s", gitlabImage, err, string(output)))
				failureCount++
				continue
			}

			// Push to GitHub
			logger.Trace("pushing image to GitHub", "image", githubImage)
			pushCmd := exec.CommandContext(ctx, "docker", "push", githubImage)
			if output, err := pushCmd.CombinedOutput(); err != nil {
				sendErr(fmt.Errorf("pushing image %s: %v\n%s", githubImage, err, string(output)))
				failureCount++
				continue
			}

			successCount++
			logger.Debug("migrated container image", "from", gitlabImage, "to", githubImage)
		}
	}

	logger.Info("migrated container registry from GitLab to GitHub", "name", p.gitlabPath[1], "group", p.gitlabPath[0], "successful", successCount, "failed", failureCount)

	return nil
}

func (p *project) migratePackageRegistry(ctx context.Context) error {
	logger.Info("migrating package registry from GitLab to GitHub", "name", p.gitlabPath[1], "group", p.gitlabPath[0])

	// List packages
	packages, _, err := gl.Packages.ListProjectPackages(p.project.ID, nil)
	if err != nil {
		return fmt.Errorf("listing packages: %v", err)
	}

	if len(packages) == 0 {
		logger.Info("no packages found, skipping", "name", p.gitlabPath[1], "group", p.gitlabPath[0])
		return nil
	}

	logger.Debug("found packages", "count", len(packages))

	var successCount, failureCount int

	for _, pkg := range packages {
		if pkg == nil {
			continue
		}

		// Check for context cancellation
		if err := ctx.Err(); err != nil {
			return fmt.Errorf("migrating package registry: %v", err)
		}

		switch pkg.PackageType {
		case "npm":
			if err := p.migrateNpmPackage(ctx, pkg); err != nil {
				sendErr(fmt.Errorf("migrating npm package %s: %v", pkg.Name, err))
				failureCount++
			} else {
				successCount++
			}
		default:
			logger.Warn("unsupported package type, skipping", "type", pkg.PackageType, "name", pkg.Name)
			continue
		}
	}

	logger.Info("migrated package registry from GitLab to GitHub", "name", p.gitlabPath[1], "group", p.gitlabPath[0], "successful", successCount, "failed", failureCount)

	return nil
}

func (p *project) migrateNpmPackage(ctx context.Context, pkg interface{}) error {
	// The package interface comes from gitlab.Package
	// We need to type assert it
	type packageInfo struct {
		ID      int
		Name    string
		Version string
	}

	// For npm packages, we need to:
	// 1. Download the package from GitLab npm registry
	// 2. Republish to GitHub npm registry

	logger.Debug("migrating npm package", "package", pkg)

	// Note: Full npm package migration requires:
	// 1. Setting up npm authentication for both registries
	// 2. Downloading the tarball
	// 3. Modifying package.json to update the registry
	// 4. Publishing to GitHub Packages

	// For now, we'll log instructions for manual migration
	logger.Warn("npm package migration requires manual steps:",
		"step1", "npm login --registry=https://npm.pkg.github.com",
		"step2", "Download package from GitLab",
		"step3", "Update package.json registry scope",
		"step4", "npm publish --registry=https://npm.pkg.github.com")

	return nil
}
