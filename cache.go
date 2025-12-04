package main

import (
	"fmt"
	"sync"

	"github.com/google/go-github/v74/github"
	"github.com/xanzy/go-gitlab"
)

const (
	githubBranchesCacheType uint8 = iota
	githubPullRequestCacheType
	githubSearchResultsCacheType
	githubUserCacheType
	gitlabUserCacheType
	labelMappingCacheType
	issueNumberMappingCacheType
	issueNodeIDMappingCacheType
	milestoneMappingCacheType
)

type objectCache struct {
	mutex *sync.RWMutex
	store map[uint8]map[string]any
}

func newObjectCache() *objectCache {
	store := make(map[uint8]map[string]any)
	store[githubBranchesCacheType] = make(map[string]any)
	store[githubPullRequestCacheType] = make(map[string]any)
	store[githubSearchResultsCacheType] = make(map[string]any)
	store[githubUserCacheType] = make(map[string]any)
	store[gitlabUserCacheType] = make(map[string]any)
	store[labelMappingCacheType] = make(map[string]any)
	store[issueNumberMappingCacheType] = make(map[string]any)
	store[issueNodeIDMappingCacheType] = make(map[string]any)
	store[milestoneMappingCacheType] = make(map[string]any)

	return &objectCache{
		mutex: new(sync.RWMutex),
		store: store,
	}
}

func (c objectCache) getGithubBranches(query string) []*github.Branch {
	c.mutex.RLock()
	defer c.mutex.RUnlock()
	if v, ok := c.store[githubBranchesCacheType][query]; ok {
		return v.([]*github.Branch)
	}
	return nil
}

func (c objectCache) setGithubBranches(query string, result []*github.Branch) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	c.store[githubBranchesCacheType][query] = result
}

func (c objectCache) getGithubPullRequest(query string) *github.PullRequest {
	c.mutex.RLock()
	defer c.mutex.RUnlock()
	if v, ok := c.store[githubPullRequestCacheType][query]; ok {
		return pointer(v.(github.PullRequest))
	}
	return nil
}

func (c objectCache) setGithubPullRequest(query string, result github.PullRequest) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	c.store[githubPullRequestCacheType][query] = result
}

func (c objectCache) getGithubSearchResults(query string) *github.IssuesSearchResult {
	c.mutex.RLock()
	defer c.mutex.RUnlock()
	if v, ok := c.store[githubSearchResultsCacheType][query]; ok {
		return pointer(v.(github.IssuesSearchResult))
	}
	return nil
}

func (c objectCache) setGithubSearchResults(query string, result github.IssuesSearchResult) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	c.store[githubSearchResultsCacheType][query] = result
}

func (c objectCache) getGithubUser(username string) *github.User {
	c.mutex.RLock()
	defer c.mutex.RUnlock()
	if v, ok := c.store[gitlabUserCacheType][username]; ok {
		return pointer(v.(github.User))
	}
	return nil
}

func (c objectCache) setGithubUser(username string, user github.User) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	c.store[gitlabUserCacheType][username] = user
}

func (c objectCache) getGitlabUser(username string) *gitlab.User {
	c.mutex.RLock()
	defer c.mutex.RUnlock()
	if v, ok := c.store[githubUserCacheType][username]; ok {
		return pointer(v.(gitlab.User))
	}
	return nil
}

func (c objectCache) setGitlabUser(username string, user gitlab.User) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	c.store[githubUserCacheType][username] = user
}

// Label mapping: GitLab label name -> GitHub label name
func (c objectCache) getLabelMapping(gitlabName string) string {
	c.mutex.RLock()
	defer c.mutex.RUnlock()
	if v, ok := c.store[labelMappingCacheType][gitlabName]; ok {
		return v.(string)
	}
	return ""
}

func (c objectCache) setLabelMapping(gitlabName, githubName string) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	c.store[labelMappingCacheType][gitlabName] = githubName
}

// Issue number mapping: GitLab issue IID -> GitHub issue number
func (c objectCache) getIssueNumberMapping(gitlabIID int) int {
	c.mutex.RLock()
	defer c.mutex.RUnlock()
	key := fmt.Sprintf("%d", gitlabIID)
	if v, ok := c.store[issueNumberMappingCacheType][key]; ok {
		return v.(int)
	}
	return 0
}

func (c objectCache) setIssueNumberMapping(gitlabIID, githubNumber int) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	key := fmt.Sprintf("%d", gitlabIID)
	c.store[issueNumberMappingCacheType][key] = githubNumber
}

// Issue node ID mapping: GitLab issue IID -> GitHub issue node ID (for GraphQL)
func (c objectCache) getIssueNodeIDMapping(gitlabIID int) string {
	c.mutex.RLock()
	defer c.mutex.RUnlock()
	key := fmt.Sprintf("%d", gitlabIID)
	if v, ok := c.store[issueNodeIDMappingCacheType][key]; ok {
		return v.(string)
	}
	return ""
}

func (c objectCache) setIssueNodeIDMapping(gitlabIID int, nodeID string) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	key := fmt.Sprintf("%d", gitlabIID)
	c.store[issueNodeIDMappingCacheType][key] = nodeID
}

// Milestone mapping: GitLab milestone ID -> GitHub milestone number
func (c objectCache) getMilestoneMapping(gitlabID int) int {
	c.mutex.RLock()
	defer c.mutex.RUnlock()
	key := fmt.Sprintf("%d", gitlabID)
	if v, ok := c.store[milestoneMappingCacheType][key]; ok {
		return v.(int)
	}
	return 0
}

func (c objectCache) setMilestoneMapping(gitlabID, githubNumber int) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	key := fmt.Sprintf("%d", gitlabID)
	c.store[milestoneMappingCacheType][key] = githubNumber
}
