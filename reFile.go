package main

import (
	"os"
	"fmt"
	"log"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/spf13/cobra"
)


type Config struct {
	SourceDir    string
	SourceString string
	TargetString string
	Workers      int
	Trial        bool
	Verbose      bool
}

type Result struct {
	FilesFound   int32
	FilesRenamed int32
	Errors       int32
}

var rootCmd = &cobra.Command{
	Use:   "reFile",
	Short: "批量重命名文件工具",
	Long: `批量重命名文件工具，支持递归处理目录，
排除隐藏目录及子目录的文件`,
	Run: func(cmd *cobra.Command, args []string) {
		runApp()
	},
}

var cfg Config

func init() {
	rootCmd.PersistentFlags().StringVarP( &cfg.SourceDir,     "dir",     "d", ".",   "源目录路径")
	rootCmd.PersistentFlags().StringVarP( &cfg.SourceString,  "from",    "f", "",    "要替换的源字符串")
	rootCmd.PersistentFlags().StringVarP( &cfg.TargetString,  "to",      "t", "",    "替换成的目标字符串")
	rootCmd.PersistentFlags().BoolVarP(   &cfg.Verbose,       "verbose", "v", false, "详细输出")
	rootCmd.PersistentFlags().IntVarP(    &cfg.Workers,       "workers", "w", 1,     "工人数")
	rootCmd.PersistentFlags().BoolVarP(   &cfg.Trial,         "test",    "T", false, "试验模式（不实际修改）")
}

func runApp() {
	// 参数验证
	if cfg.SourceString == "" {
		log.Fatal("必须指定要替换的源字符串（--from 参数）")
	}
	
	if cfg.TargetString == "" {
		log.Fatal("必须指定替换成的目标字符串（--to 参数）")
	}
	
	if cfg.Workers <= 0 {
		log.Fatal("工人数必须大于0")
	}
	
	// 确保源目录是绝对路径
	absSourceDir, err := filepath.Abs(cfg.SourceDir)
	if err != nil {
		log.Fatalf("无法获取源目录的绝对路径: %v", err)
	}
	cfg.SourceDir = absSourceDir
	
	result, err := Run(&cfg)
	if err != nil {
		log.Fatalf("解析过程时发生错误: %v", err)
	}

	log.Printf("\n最终结果:\n")
	log.Printf("  发现的文件数: %d\n", result.FilesFound)
	log.Printf("  改名的文件数: %d\n", result.FilesRenamed)
	log.Printf("  错误: %d\n", result.Errors)

	if cfg.Trial {
		log.Println("\n注意：本次运行在试验模式下，未实际执行重命名操作.")
	}
}

func main() {
	if err := rootCmd.Execute(); err != nil {
		fmt.Println(err)
		os.Exit(1)
	}
}

func Run(config *Config) (*Result, error) {
	fmt.Printf("开始文件改名...:\n")
	fmt.Printf("  源目录名: %s\n", config.SourceDir)
	fmt.Printf("  源字符串: '%s'\n", config.SourceString)
	fmt.Printf("  目标字符串: '%s'\n", config.TargetString)
	fmt.Printf("  工人数: %d\n", config.Workers)
	fmt.Printf("  试验模式: %v\n", config.Trial)
	fmt.Println()

	result := &Result{}
	err := processDirectory(config, result)
	if err != nil {
		return nil, err
	}

	return result, nil
}

func processDirectory(config *Config, result *Result) error {
	// Channel for file paths
	fileChan := make(chan string, 1000)
	
	// Wait group for workers
	var wg sync.WaitGroup
	
	// Start worker goroutines
	for i := 0; i < config.Workers; i++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			processFiles(config, result, fileChan, workerID)
		}(i)
	}
	
	// Walk directory and send files to channel
	err := filepath.Walk(config.SourceDir, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			atomic.AddInt32(&result.Errors, 1)
			if config.Verbose {
				log.Printf("遍历 %s 目录时发生错误: %v", path, err)
			}
			return nil
		}
		
		// Skip hidden directories and their contents based on attributes
		if info.IsDir() {
			hidden, err := isHidden(path, info)
			if err != nil {
				if config.Verbose {
					log.Printf("检查 %s 目录隐藏属性时发生错误: %v", path, err)
				}
			}
			
			if hidden {
				if config.Verbose {
					log.Printf("跳过隐藏目录: %s\n", path)
				}
				return filepath.SkipDir
			}
			return nil
		}
		
		// Skip non-regular files and hidden files
		if !info.Mode().IsRegular() {
			return nil
		}
		
		hidden, err := isHidden(path, info)
		if err != nil {
			if config.Verbose {
				log.Printf("检查 %s 目录隐藏属性时发生错误: %v", path, err)
			}
		}
		
		if hidden {
			if config.Verbose {
				log.Printf("跳过隐藏文件: %s\n", path)
			}
			return nil
		}
		
		atomic.AddInt32(&result.FilesFound, 1)
		fileChan <- path
		return nil
	})
	
	close(fileChan)
	wg.Wait()
	
	return err
}

func processFiles(config *Config, result *Result, fileChan <-chan string, workerID int) {
	for filePath := range fileChan {
		err := processSingleFile(config, result, filePath)
		if err != nil && config.Verbose {
			log.Printf("工人 %d: 处理 %s 文件发生错误: %v", workerID, filePath, err)
		}
	}
}

func processSingleFile(config *Config, result *Result, filePath string) error {
	dir := filepath.Dir(filePath)
	oldName := filepath.Base(filePath)

	newName := strings.ReplaceAll(oldName, config.SourceString, config.TargetString)

	// If no change needed, skip
	if newName == oldName {
		// if config.Verbose {
		//   log.Printf("文件不需要改名: %s\n", filePath)
		// }
		return nil
	}

	newFilePath := filepath.Join(dir, newName)

	if config.Trial {
		// log.Printf("[试验] 改名: %s -> %s\n", oldName, newName)
  	result.FilesRenamed++
		return nil
	}

	// Check if target file already exists
	if _, err := os.Stat(newFilePath); err == nil {
		result.Errors++
		return fmt.Errorf("目标文件已经存在: %s", newFilePath)
	}

	// Perform actual rename
	err := os.Rename(filePath, newFilePath)
	if err != nil {
		result.Errors++
		return fmt.Errorf("文件 %s 改名为 %s 时发生错误: %w", filePath, newFilePath, err)
	}

	result.FilesRenamed++
	log.Printf("文件改名: %s -> %s\n", oldName, newName)
	return nil
}

// isHidden checks if a file or directory is hidden based on system attributes
func isHidden(path string, info os.FileInfo) (bool, error) {
	// Always skip current and parent directory entries
	name := info.Name()
	if name == "." || name == ".." {
		return false, nil
	}
	
	return isHiddenDir(path, info)
}

