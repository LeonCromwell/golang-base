package models

import (
	"context"
	"errors"
	"os"
	"time"

	"spax-rag/db"
	"spax-rag/forms"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/mongo"
)

// Response represents the top-level structure
type AllArticleResponse struct {
	Results []Result `json:"results"`
}

type OneArticleResponse struct {
	Data ArticleResponse `json:"data"`
}

// Result represents each result item
type Result struct {
	Data []ArticleResponse `json:"data"`
	Meta Meta              `json:"meta"`
}

// Article represents an individual article
type ArticleResponse struct {
	ID        primitive.ObjectID `json:"id" bson:"_id,omitempty"`
	Title     string             `json:"title"`
	Content   string             `json:"content"`
	UpdatedAt time.Time          `json:"updated_at"`
	CreatedAt time.Time          `json:"created_at"`
	User      UserResponse       `json:"user"`
}

// User represents the article's author
type UserResponse struct {
	ID    primitive.ObjectID `json:"id" bson:"_id,omitempty"`
	Name  string             `json:"name"`
	Email string             `json:"email"`
}

// Meta represents metadata for pagination or total count
type Meta struct {
	Total int64 `json:"total"`
}

// Article ...
type Article struct {
	ID        primitive.ObjectID `bson:"_id,omitempty" json:"id"`
	UserID    primitive.ObjectID `bson:"user_id" json:"-"`
	Title     string             `bson:"title" json:"title"`
	Content   string             `bson:"content" json:"content"`
	UpdatedAt time.Time          `bson:"updated_at" json:"updated_at"`
	CreatedAt time.Time          `bson:"created_at" json:"created_at"`
	User      *User              `bson:"user" json:"user"`
}

// ArticleModel ...
type ArticleModel struct{}

// Create ...
func (m ArticleModel) Create(userID primitive.ObjectID, form forms.CreateArticleForm) (articleID primitive.ObjectID, err error) {
	collection := db.GetDB().Database(os.Getenv("DB_NAME")).Collection("articles")

	article := Article{
		UserID:    userID,
		Title:     form.Title,
		Content:   form.Content,
		CreatedAt: time.Now(),
		UpdatedAt: time.Now(),
	}

	result, err := collection.InsertOne(context.Background(), article)
	if err != nil {
		return primitive.NilObjectID, err
	}

	return result.InsertedID.(primitive.ObjectID), nil
}

// One ...
func (m ArticleModel) One(userID primitive.ObjectID, id primitive.ObjectID) (article Article, err error) {
	collection := db.GetDB().Database(os.Getenv("DB_NAME")).Collection("articles")

	filter := bson.M{
		"_id":     id,
		"user_id": userID,
	}

	err = collection.FindOne(context.Background(), filter).Decode(&article)
	if err != nil {
		if err == mongo.ErrNoDocuments {
			return Article{}, errors.New("article not found")
		}
		return Article{}, err
	}

	return article, nil
}

// All ...
func (m ArticleModel) All(userID primitive.ObjectID) (articles []Article, err error) {
	collection := db.GetDB().Database(os.Getenv("DB_NAME")).Collection("articles")

	filter := bson.M{"user_id": userID}

	cursor, err := collection.Find(context.Background(), filter)
	if err != nil {
		return nil, err
	}
	defer cursor.Close(context.Background())

	if err = cursor.All(context.Background(), &articles); err != nil {
		return nil, err
	}

	return articles, nil
}

// Update ...
func (m ArticleModel) Update(userID primitive.ObjectID, id primitive.ObjectID, form forms.CreateArticleForm) (err error) {
	collection := db.GetDB().Database(os.Getenv("DB_NAME")).Collection("articles")

	filter := bson.M{
		"_id":     id,
		"user_id": userID,
	}

	update := bson.M{
		"$set": bson.M{
			"title":      form.Title,
			"content":    form.Content,
			"updated_at": time.Now(),
		},
	}

	result, err := collection.UpdateOne(context.Background(), filter, update)
	if err != nil {
		return err
	}

	if result.MatchedCount == 0 {
		return errors.New("no article found to update")
	}

	return nil
}

// Delete ...
func (m ArticleModel) Delete(userID primitive.ObjectID, id primitive.ObjectID) (err error) {
	collection := db.GetDB().Database(os.Getenv("DB_NAME")).Collection("articles")

	filter := bson.M{
		"_id":     id,
		"user_id": userID,
	}

	result, err := collection.DeleteOne(context.Background(), filter)
	if err != nil {
		return err
	}

	if result.DeletedCount == 0 {
		return errors.New("no article found to delete")
	}

	return nil
}
