package main

import (
	"context"
	"fmt"
	"strings"

	"github.com/google/go-github/v74/github"
	"github.com/xanzy/go-gitlab"
)

// convertScopedLabelName converts GitLab scoped labels to GitHub-friendly format
// "type::bug" -> "type: bug"
func convertScopedLabelName(name string) string {
	return strings.Replace(name, "::", ": ", 1)
}

// convertLabelColor converts GitLab color format to GitHub format
// "#FF5733" -> "FF5733"
func convertLabelColor(color string) string {
	return strings.TrimPrefix(color, "#")
}

func (p *project) migrateLabels(ctx context.Context) error {
	logger.Info("migrating labels from GitLab to GitHub", "name", p.gitlabPath[1], "group", p.gitlabPath[0])

	// Fetch all GitLab labels
	var gitlabLabels []*gitlab.Label
	opts := &gitlab.ListLabelsOptions{
		ListOptions: gitlab.ListOptions{PerPage: 100},
	}

	for {
		result, resp, err := gl.Labels.ListLabels(p.project.ID, opts)
		if err != nil {
			return fmt.Errorf("listing gitlab labels: %v", err)
		}

		gitlabLabels = append(gitlabLabels, result...)

		if resp.NextPage == 0 {
			break
		}

		opts.Page = resp.NextPage
	}

	logger.Debug("found GitLab labels", "count", len(gitlabLabels))

	// Fetch existing GitHub labels
	var githubLabels []*github.Label
	ghOpts := &github.ListOptions{PerPage: 100}

	for {
		result, resp, err := gh.Issues.ListLabels(ctx, p.githubPath[0], p.githubPath[1], ghOpts)
		if err != nil {
			return fmt.Errorf("listing github labels: %v", err)
		}

		githubLabels = append(githubLabels, result...)

		if resp.NextPage == 0 {
			break
		}

		ghOpts.Page = resp.NextPage
	}

	// Build a map of existing GitHub labels (by name, case-insensitive)
	existingLabels := make(map[string]*github.Label)
	for _, label := range githubLabels {
		if label.Name != nil {
			existingLabels[strings.ToLower(*label.Name)] = label
		}
	}

	var createdCount, updatedCount, skippedCount int

	for _, gitlabLabel := range gitlabLabels {
		if gitlabLabel == nil {
			continue
		}

		// Check for context cancellation
		if err := ctx.Err(); err != nil {
			return fmt.Errorf("migrating labels: %v", err)
		}

		// Convert the label name and color
		githubName := convertScopedLabelName(gitlabLabel.Name)
		githubColor := convertLabelColor(gitlabLabel.Color)

		// Store the mapping for later use
		cache.setLabelMapping(gitlabLabel.Name, githubName)

		// Check if label already exists
		if existingLabel, ok := existingLabels[strings.ToLower(githubName)]; ok {
			// Check if we need to update
			needsUpdate := false
			if existingLabel.Color == nil || *existingLabel.Color != githubColor {
				needsUpdate = true
			}
			if existingLabel.Description == nil || *existingLabel.Description != gitlabLabel.Description {
				needsUpdate = true
			}

			if needsUpdate {
				logger.Debug("updating label", "name", githubName)
				updateLabel := &github.Label{
					Name:        &githubName,
					Color:       &githubColor,
					Description: &gitlabLabel.Description,
				}
				if _, _, err := gh.Issues.EditLabel(ctx, p.githubPath[0], p.githubPath[1], githubName, updateLabel); err != nil {
					sendErr(fmt.Errorf("updating label %s: %v", githubName, err))
					continue
				}
				updatedCount++
			} else {
				logger.Trace("label already up-to-date", "name", githubName)
				skippedCount++
			}
		} else {
			// Create new label
			logger.Debug("creating label", "name", githubName, "color", githubColor)
			newLabel := &github.Label{
				Name:        &githubName,
				Color:       &githubColor,
				Description: &gitlabLabel.Description,
			}
			if _, _, err := gh.Issues.CreateLabel(ctx, p.githubPath[0], p.githubPath[1], newLabel); err != nil {
				sendErr(fmt.Errorf("creating label %s: %v", githubName, err))
				continue
			}
			createdCount++
		}
	}

	logger.Info("migrated labels from GitLab to GitHub", "name", p.gitlabPath[1], "group", p.gitlabPath[0], "created", createdCount, "updated", updatedCount, "skipped", skippedCount)

	return nil
}

// getGithubLabelName returns the GitHub label name for a GitLab label name
func getGithubLabelName(gitlabLabelName string) string {
	if githubName := cache.getLabelMapping(gitlabLabelName); githubName != "" {
		return githubName
	}
	// If not in cache, convert on the fly
	return convertScopedLabelName(gitlabLabelName)
}
